// api/agent-merge.js
// Companies AI Analyst — Merge Approved Data to Live DB
// POST /api/agent-merge
// Reads approved/edited rows from Companies_Analyst_AGENT
// Writes to live MongoDB tables in BigQuery
// Supports dry_run=true for safe preview before writing

const { BigQuery } = require('@google-cloud/bigquery');

const PROJECT       = 'for-ga4-bitquery-new';
const DS_APP        = 'qd_cp_app_events';
const LOCATION      = 'us-central1';
const AGENT_VERSION = 'companies-analyst-v2-gemini';

// ── Table references ───────────────────────────────────────────────────────────
const STAGING        = PROJECT + '.' + DS_APP + '.Companies_Analyst_AGENT';
const TBL_COMPANIES  = PROJECT + '.' + DS_APP + '.main_db_cln_company_lists';
const TBL_FUNDING    = PROJECT + '.' + DS_APP + '.main_db_cln_funding_investment_lists';
const TBL_TEAM       = PROJECT + '.' + DS_APP + '.main_db_cln_professionals';
const TBL_PRODUCTS   = PROJECT + '.' + DS_APP + '.main_db_cln_company_products';

function getBigQueryClient() {
  const credentials = JSON.parse(process.env.GOOGLE_SERVICE_ACCOUNT_JSON);
  return new BigQuery({ projectId: credentials.project_id, credentials });
}

function isAuthorized(req) {
  const key = process.env.ADMIN_API_KEY || 'coinpedia-admin-2026';
  return req.headers.authorization === ('Bearer ' + key);
}

// ── Main handler ───────────────────────────────────────────────────────────────
module.exports = async function handler(req, res) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization');
  if (req.method === 'OPTIONS') return res.status(200).end();
  if (req.method !== 'POST')   return res.status(405).json({ error: 'Method not allowed' });
  if (!isAuthorized(req))      return res.status(401).json({ error: 'Unauthorized' });

  var startTime = Date.now();

  try {
    var body       = req.body;
    var dry_run    = body.dry_run    || false;
    var company_id = body.company_id || null;  // optional — limit to one company
    var section    = body.section    || null;  // optional — limit to one section

    var bigquery = getBigQueryClient();

    // ── 1. Fetch all approved/edited rows from staging ─────────────────────────
    var approvedRows = await fetchApprovedRows(bigquery, company_id, section);

    if (!approvedRows.length) {
      return res.status(200).json({
        success:  true,
        message:  'No approved rows found to merge',
        dry_run:  dry_run,
        duration: ((Date.now() - startTime) / 1000).toFixed(1) + 's'
      });
    }

    // ── 2. Group by section ────────────────────────────────────────────────────
    var bySection = { about: [], details: [], funding: [], team: [], products: [] };
    for (var i = 0; i < approvedRows.length; i++) {
      var row = approvedRows[i];
      if (bySection[row.section]) bySection[row.section].push(row);
    }

    var mergeResults = {
      about:    { attempted: 0, merged: 0 },
      details:  { attempted: 0, merged: 0 },
      funding:  { attempted: 0, merged: 0 },
      team:     { attempted: 0, merged: 0 },
      products: { attempted: 0, merged: 0 }
    };

    var mergedIds = [];

    // ── 3. Merge each section ──────────────────────────────────────────────────

    // ABOUT — UPDATE company description + tagline
    if (bySection.about.length > 0) {
      mergeResults.about.attempted = bySection.about.length;
      if (!dry_run) {
        var ids = await mergeAbout(bigquery, bySection.about);
        mergeResults.about.merged = ids.length;
        mergedIds = mergedIds.concat(ids);
      } else {
        mergeResults.about.merged = bySection.about.length;
      }
    }

    // DETAILS — UPDATE company sidebar fields
    if (bySection.details.length > 0) {
      mergeResults.details.attempted = bySection.details.length;
      if (!dry_run) {
        var ids = await mergeDetails(bigquery, bySection.details);
        mergeResults.details.merged = ids.length;
        mergedIds = mergedIds.concat(ids);
      } else {
        mergeResults.details.merged = bySection.details.length;
      }
    }

    // FUNDING — INSERT new funding rounds
    if (bySection.funding.length > 0) {
      mergeResults.funding.attempted = bySection.funding.length;
      if (!dry_run) {
        var ids = await mergeFunding(bigquery, bySection.funding);
        mergeResults.funding.merged = ids.length;
        mergedIds = mergedIds.concat(ids);
      } else {
        mergeResults.funding.merged = bySection.funding.length;
      }
    }

    // TEAM — INSERT new team members
    if (bySection.team.length > 0) {
      mergeResults.team.attempted = bySection.team.length;
      if (!dry_run) {
        var ids = await mergeTeam(bigquery, bySection.team);
        mergeResults.team.merged = ids.length;
        mergedIds = mergedIds.concat(ids);
      } else {
        mergeResults.team.merged = bySection.team.length;
      }
    }

    // PRODUCTS — INSERT new products
    if (bySection.products.length > 0) {
      mergeResults.products.attempted = bySection.products.length;
      if (!dry_run) {
        var ids = await mergeProducts(bigquery, bySection.products);
        mergeResults.products.merged = ids.length;
        mergedIds = mergedIds.concat(ids);
      } else {
        mergeResults.products.merged = bySection.products.length;
      }
    }

    // ── 4. Mark staging rows as merged ────────────────────────────────────────
    if (!dry_run && mergedIds.length > 0) {
      await markAsMerged(bigquery, mergedIds);
    }

    var totalMerged = Object.values(mergeResults).reduce(function(s, v) { return s + v.merged; }, 0);
    var duration    = ((Date.now() - startTime) / 1000).toFixed(1);

    return res.status(200).json({
      success:       true,
      dry_run:       dry_run,
      total_rows:    approvedRows.length,
      total_merged:  totalMerged,
      sections:      mergeResults,
      duration:      duration + 's',
      message:       dry_run
        ? 'Dry run complete — no data written. Set dry_run=false to apply.'
        : totalMerged + ' rows merged to live DB successfully'
    });

  } catch (error) {
    console.error('[AgentMerge] Fatal: ' + error.message);
    return res.status(500).json({ success: false, error: error.message });
  }
};

// ── Fetch approved rows from staging ──────────────────────────────────────────
async function fetchApprovedRows(bigquery, company_id, section) {
  var conditions = ["status IN ('approved', 'edited')"];
  if (company_id) conditions.push("company_id = '" + company_id.replace(/'/g, "''") + "'");
  if (section)    conditions.push("section = '"    + section.replace(/'/g, "''")    + "'");

  var query = 'SELECT'
    + '  id, company_id, company_name, company_url,'
    + '  section, field_name,'
    + '  current_value, agent_value,'
    + '  TO_JSON_STRING(agent_data) AS agent_data,'
    + '  source_url, source_name, confidence,'
    + '  status, final_value'
    + ' FROM `' + STAGING + '`'
    + ' WHERE ' + conditions.join(' AND ')
    + ' ORDER BY company_id, section, field_name';

  var result = await bigquery.query({ query: query, location: LOCATION });
  var rows   = result[0] || [];

  // Parse agent_data JSON strings
  for (var i = 0; i < rows.length; i++) {
    if (rows[i].agent_data && typeof rows[i].agent_data === 'string') {
      try { rows[i].agent_data = JSON.parse(rows[i].agent_data); } catch (e) {}
    }
    // Use final_value if human edited, otherwise agent_value
    rows[i].merge_value = rows[i].final_value || rows[i].agent_value;
  }

  return rows;
}

// ── ABOUT — UPDATE company description + tagline ──────────────────────────────
// BigQuery JSON fields can't be partially updated — use JSON_SET workaround
async function mergeAbout(bigquery, rows) {
  var mergedIds = [];

  // Group by company_id
  var byCompany = {};
  for (var i = 0; i < rows.length; i++) {
    var r = rows[i];
    if (!byCompany[r.company_id]) byCompany[r.company_id] = {};
    byCompany[r.company_id][r.field_name] = r.merge_value;
    if (!byCompany[r.company_id]._ids) byCompany[r.company_id]._ids = [];
    byCompany[r.company_id]._ids.push(r.id);
  }

  for (var companyId in byCompany) {
    var fields = byCompany[companyId];
    var setClauses = [];

    if (fields.company_description) {
      setClauses.push(
        "JSON_VALUE(data, '$.company_description') IS DISTINCT FROM "
        + "'" + fields.company_description.replace(/'/g, "''").substring(0, 2000) + "'"
      );
    }

    // Build UPDATE using JSON_SET for each field
    var jsonSetExpr = 'data';
    if (fields.company_description) {
      jsonSetExpr = "JSON_SET(" + jsonSetExpr
        + ", '$.company_description'"
        + ", '" + fields.company_description.replace(/'/g, "''").substring(0, 2000) + "')";
    }
    if (fields.tagline) {
      jsonSetExpr = "JSON_SET(" + jsonSetExpr
        + ", '$.describe_in_one_line'"
        + ", '" + fields.tagline.replace(/'/g, "''").substring(0, 200) + "')";
    }

    if (jsonSetExpr !== 'data') {
      var query = 'UPDATE `' + TBL_COMPANIES + '`'
        + ' SET data = ' + jsonSetExpr
        + " WHERE JSON_VALUE(data, '$._id') = '" + companyId.replace(/'/g, "''") + "'";

      var job = await bigquery.createQueryJob({ query: query, location: LOCATION });
      await job[0].getQueryResults({ maxResults: 0 });
      mergedIds = mergedIds.concat(fields._ids);
      console.log('[Merge] About updated for company: ' + companyId);
    }
  }

  return mergedIds;
}

// ── DETAILS — UPDATE sidebar fields (launch_date, location, size, etc.) ───────
async function mergeDetails(bigquery, rows) {
  var mergedIds = [];

  var byCompany = {};
  for (var i = 0; i < rows.length; i++) {
    var r = rows[i];
    if (!byCompany[r.company_id]) byCompany[r.company_id] = { _ids: [] };
    byCompany[r.company_id][r.field_name] = r.merge_value;
    byCompany[r.company_id]._ids.push(r.id);
  }

  // Map field_name to JSON path in data column
  var fieldMap = {
    launch_date:  '$.launch_date',
    location:     '$.company_location',
    company_size: '$.company_size',
    valuation:    '$.valuation',
    email:        '$.email'
  };

  for (var companyId in byCompany) {
    var fields    = byCompany[companyId];
    var jsonSetExpr = 'data';

    for (var fieldName in fieldMap) {
      if (fields[fieldName]) {
        var jsonPath = fieldMap[fieldName];
        var val = fields[fieldName].replace(/'/g, "''").substring(0, 500);
        jsonSetExpr = 'JSON_SET(' + jsonSetExpr
          + ", '" + jsonPath + "'"
          + ", '" + val + "')";
      }
    }

    if (jsonSetExpr !== 'data') {
      var query = 'UPDATE `' + TBL_COMPANIES + '`'
        + ' SET data = ' + jsonSetExpr
        + " WHERE JSON_VALUE(data, '$._id') = '" + companyId.replace(/'/g, "''") + "'";

      var job = await bigquery.createQueryJob({ query: query, location: LOCATION });
      await job[0].getQueryResults({ maxResults: 0 });
      mergedIds = mergedIds.concat(fields._ids);
      console.log('[Merge] Details updated for company: ' + companyId);
    }
  }

  return mergedIds;
}

// ── FUNDING — INSERT new funding rounds ───────────────────────────────────────
async function mergeFunding(bigquery, rows) {
  if (!rows.length) return [];

  var valuesList = [];
  var ids        = [];

  for (var i = 0; i < rows.length; i++) {
    var r   = rows[i];
    var d   = r.agent_data || {};
    var now = 'CURRENT_TIMESTAMP()';

    var dataJson = JSON.stringify({
      company_id:        r.company_id,
      company_name:      r.company_name,
      investor_name:     d.investor_name     || null,
      investor_category: d.investor_category || null,
      funding_type:      d.funding_type      || null,
      funding_date:      d.funding_date      || null,
      amount:            d.amount            || null,
      currency:          d.currency          || 'USD',
      invested_by:       d.invested_by       || null,
      data_source:       'companies-ai-analyst',
      source_url:        r.source_url        || null,
      created_at:        new Date().toISOString()
    }).replace(/'/g, "''");

    var metaJson = JSON.stringify({
      source_timestamp: new Date().toISOString(),
      agent_version: AGENT_VERSION
    }).replace(/'/g, "''");

    var newId = 'agent_funding_' + Date.now() + '_' + i;
    valuesList.push("('" + newId + "', '" + dataJson + "', '" + metaJson + "')");
    ids.push(r.id);
  }

  var query = 'INSERT INTO `' + TBL_FUNDING + '` (_id, data, datastream_metadata)'
    + ' VALUES ' + valuesList.join(',\n');

  var job = await bigquery.createQueryJob({ query: query, location: LOCATION });
  await job[0].getQueryResults({ maxResults: 0 });
  console.log('[Merge] Funding: ' + ids.length + ' rounds inserted');
  return ids;
}

// ── TEAM — INSERT new team members ────────────────────────────────────────────
async function mergeTeam(bigquery, rows) {
  if (!rows.length) return [];

  var valuesList = [];
  var ids        = [];

  for (var i = 0; i < rows.length; i++) {
    var r = rows[i];
    var d = r.agent_data || {};

    var dataJson = JSON.stringify({
      company_id:      r.company_id,
      company_name:    r.company_name,
      full_name:       d.full_name       || null,
      current_position: d.role           || null,
      member_type:     d.member_type     || 'team',
      linkedin:        d.linkedin_url    || null,
      twitter:         d.twitter_url     || null,
      profile_image:   null,
      about_in_one_line: null,
      approval_status: '1',
      data_source:     'companies-ai-analyst',
      source_url:      r.source_url      || null,
      created_at:      new Date().toISOString()
    }).replace(/'/g, "''");

    var metaJson = JSON.stringify({
      source_timestamp: new Date().toISOString(),
      agent_version: AGENT_VERSION
    }).replace(/'/g, "''");

    var newId = 'agent_team_' + Date.now() + '_' + i;
    valuesList.push("('" + newId + "', '" + dataJson + "', '" + metaJson + "')");
    ids.push(r.id);
  }

  var query = 'INSERT INTO `' + TBL_TEAM + '` (_id, data, datastream_metadata)'
    + ' VALUES ' + valuesList.join(',\n');

  var job = await bigquery.createQueryJob({ query: query, location: LOCATION });
  await job[0].getQueryResults({ maxResults: 0 });
  console.log('[Merge] Team: ' + ids.length + ' members inserted');
  return ids;
}

// ── PRODUCTS — INSERT new products ────────────────────────────────────────────
async function mergeProducts(bigquery, rows) {
  if (!rows.length) return [];

  var valuesList = [];
  var ids        = [];

  for (var i = 0; i < rows.length; i++) {
    var r = rows[i];
    var d = r.agent_data || {};

    var dataJson = JSON.stringify({
      company_id:          r.company_id,
      company_name:        r.company_name,
      product_name:        d.product_name        || null,
      product_description: d.product_description || null,
      product_url:         d.product_url         || null,
      product_category:    d.product_category    || null,
      data_source:         'companies-ai-analyst',
      source_url:          r.source_url          || null,
      created_at:          new Date().toISOString()
    }).replace(/'/g, "''");

    var metaJson = JSON.stringify({
      source_timestamp: new Date().toISOString(),
      agent_version: AGENT_VERSION
    }).replace(/'/g, "''");

    var newId = 'agent_product_' + Date.now() + '_' + i;
    valuesList.push("('" + newId + "', '" + dataJson + "', '" + metaJson + "')");
    ids.push(r.id);
  }

  var query = 'INSERT INTO `' + TBL_PRODUCTS + '` (_id, data, datastream_metadata)'
    + ' VALUES ' + valuesList.join(',\n');

  var job = await bigquery.createQueryJob({ query: query, location: LOCATION });
  await job[0].getQueryResults({ maxResults: 0 });
  console.log('[Merge] Products: ' + ids.length + ' products inserted');
  return ids;
}

// ── Mark staging rows as merged ───────────────────────────────────────────────
async function markAsMerged(bigquery, ids) {
  if (!ids.length) return;
  var idList = ids.map(function(id) { return "'" + id.replace(/'/g, "''") + "'"; }).join(',');
  var query  = 'UPDATE `' + STAGING + '`'
    + " SET status = 'merged', reviewed_at = CURRENT_TIMESTAMP()"
    + ' WHERE id IN (' + idList + ')';
  var job = await bigquery.createQueryJob({ query: query, location: LOCATION });
  await job[0].getQueryResults({ maxResults: 0 });
  console.log('[Merge] Marked ' + ids.length + ' staging rows as merged');
}
