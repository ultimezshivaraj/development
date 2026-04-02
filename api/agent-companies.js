// api/agent-companies.js
// Companies AI Analyst — Companies List Endpoint
// GET /api/agent-companies
// Query params: ?page=1&limit=50&search=binance&sort=priority

const { BigQuery } = require('@google-cloud/bigquery');

const PROJECT      = 'for-ga4-bitquery-new';
const DS_APP       = 'qd_cp_app_events';
const LOCATION     = 'us-central1';
const TBL_COMPANIES = PROJECT + '.' + DS_APP + '.main_db_cln_company_lists';
const TBL_STAGING   = PROJECT + '.' + DS_APP + '.Companies_Analyst_AGENT';

function getBQ() {
  var creds = JSON.parse(process.env.GOOGLE_SERVICE_ACCOUNT_JSON);
  return new BigQuery({ projectId: creds.project_id, credentials: creds });
}

function isAuthorized(req) {
  var adminKey    = process.env.ADMIN_API_KEY    || 'coinpedia-admin-2026';
  var employeeKey = process.env.EMPLOYEE_API_KEY || 'coinpedia-team-2026';
  var auth        = req.headers.authorization;
  return auth === ('Bearer ' + adminKey) || auth === ('Bearer ' + employeeKey);
}

module.exports = async function handler(req, res) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization');
  if (req.method === 'OPTIONS') return res.status(200).end();
  if (req.method !== 'GET')    return res.status(405).json({ error: 'Method not allowed' });
  if (!isAuthorized(req))      return res.status(401).json({ error: 'Unauthorized' });

  var t0 = Date.now();

  try {
    var page   = Math.max(1, parseInt(req.query.page)  || 1);
    var limit  = Math.min(50, parseInt(req.query.limit) || 50);
    var search = (req.query.search || '').trim().toLowerCase();
    var sort   = req.query.sort || 'priority'; // priority | score | views | name
    var offset = (page - 1) * limit;

    var bq = getBQ();

    // ── Build search filter ──────────────────────────────────────────────────
    var searchFilter = search
      ? "AND LOWER(JSON_VALUE(data,'$.company_name')) LIKE '%" + search.replace(/'/g,"''") + "%'"
      : '';

    // ── Sort order ────────────────────────────────────────────────────────────
    var sortClause = 'ORDER BY enrichment_priority DESC';
    if (sort === 'score')  sortClause = 'ORDER BY profile_score DESC';
    if (sort === 'views')  sortClause = 'ORDER BY view_count DESC';
    if (sort === 'name')   sortClause = 'ORDER BY company_name ASC';

    // ── Main query — companies with missing field flags ────────────────────────
    var mainQuery = [
      'SELECT',
      "  JSON_VALUE(data,'$._id')               AS company_id,",
      "  JSON_VALUE(data,'$.company_name')       AS company_name,",
      "  JSON_VALUE(data,'$.company_url')        AS company_url,",
      "  JSON_VALUE(data,'$.website_link')       AS website,",
      "  JSON_VALUE(data,'$.profile_image')      AS profile_image,",
      "  JSON_VALUE(data,'$.primary_category')   AS category,",
      "  JSON_VALUE(data,'$.company_location')   AS location,",
      "  CAST(JSON_VALUE(data,'$.profile_score') AS INT64) AS profile_score,",
      "  CAST(JSON_VALUE(data,'$.view_counts')   AS INT64) AS view_count,",
      '',
      '  -- Missing field flags (1 = missing)',
      "  CASE WHEN JSON_VALUE(data,'$.company_description') IS NULL",
      "    OR LENGTH(JSON_VALUE(data,'$.company_description')) < 20 THEN 1 ELSE 0 END AS missing_description,",
      "  CASE WHEN JSON_VALUE(data,'$.describe_in_one_line') IS NULL THEN 1 ELSE 0 END AS missing_tagline,",
      "  CASE WHEN JSON_VALUE(data,'$.launch_date')          IS NULL THEN 1 ELSE 0 END AS missing_launch_date,",
      "  CASE WHEN JSON_VALUE(data,'$.company_location')     IS NULL THEN 1 ELSE 0 END AS missing_location,",
      "  CASE WHEN JSON_VALUE(data,'$.company_size')         IS NULL THEN 1 ELSE 0 END AS missing_company_size,",
      "  CASE WHEN JSON_VALUE(data,'$.email')                IS NULL THEN 1 ELSE 0 END AS missing_email,",
      "  CASE WHEN JSON_VALUE(data,'$.valuation')            IS NULL THEN 1 ELSE 0 END AS missing_valuation,",
      '',
      '  -- Enrichment priority score',
      '  (',
      "    CAST(JSON_VALUE(data,'$.view_counts') AS INT64) * 2",
      "    + (100 - CAST(JSON_VALUE(data,'$.profile_score') AS INT64)) * 3",
      "    + CASE WHEN JSON_VALUE(data,'$.company_description') IS NULL THEN 50 ELSE 0 END",
      "    + CASE WHEN JSON_VALUE(data,'$.launch_date')          IS NULL THEN 20 ELSE 0 END",
      "    + CASE WHEN JSON_VALUE(data,'$.valuation')            IS NULL THEN 20 ELSE 0 END",
      "    + CASE WHEN JSON_VALUE(data,'$.email')                IS NULL THEN 10 ELSE 0 END",
      '  ) AS enrichment_priority',
      '',
      'FROM `' + TBL_COMPANIES + '`',
      "WHERE JSON_VALUE(data,'$.active_status') = '1'",
      "  AND JSON_VALUE(data,'$.company_name') IS NOT NULL",
      searchFilter,
      sortClause,
      'LIMIT ' + limit + ' OFFSET ' + offset
    ].filter(Boolean).join('\n');

    // ── Count query ───────────────────────────────────────────────────────────
    var countQuery = [
      'SELECT COUNT(*) AS total',
      'FROM `' + TBL_COMPANIES + '`',
      "WHERE JSON_VALUE(data,'$.active_status') = '1'",
      "  AND JSON_VALUE(data,'$.company_name') IS NOT NULL",
      searchFilter
    ].filter(Boolean).join('\n');

    // ── Last enrichment per company ───────────────────────────────────────────
    var enrichQuery = [
      'SELECT',
      '  company_id,',
      '  MAX(CAST(created_at AS STRING))   AS last_run_at,',
      "  COUNTIF(status = 'pending')       AS pending_count,",
      "  COUNTIF(status = 'approved')      AS approved_count,",
      "  COUNTIF(status = 'merged')        AS merged_count,",
      '  COUNT(*) AS total_staged',
      'FROM `' + TBL_STAGING + '`',
      'GROUP BY company_id'
    ].join('\n');

    // Run all 3 in parallel
    var results = await Promise.all([
      bq.query({ query: mainQuery,  location: LOCATION }),
      bq.query({ query: countQuery, location: LOCATION }),
      bq.query({ query: enrichQuery,location: LOCATION })
    ]);

    var companies   = results[0][0] || [];
    var total       = Number((results[1][0][0] || {}).total) || 0;
    var enrichMap   = {};
    (results[2][0] || []).forEach(function(r) {
      enrichMap[r.company_id] = r;
    });

    // ── Build response rows ────────────────────────────────────────────────────
    var rows = companies.map(function(c) {
      var enrich = enrichMap[c.company_id] || {};
      var score  = Number(c.profile_score) || 0;
      var views  = Number(c.view_count)    || 0;

      // List which fields are missing
      var missing = [];
      if (c.missing_description)  missing.push('description');
      if (c.missing_tagline)       missing.push('tagline');
      if (c.missing_launch_date)   missing.push('launch_date');
      if (c.missing_location)      missing.push('location');
      if (c.missing_company_size)  missing.push('company_size');
      if (c.missing_email)         missing.push('email');
      if (c.missing_valuation)     missing.push('valuation');

      // Enrichment status
      var enrichStatus = 'not_run';
      if (enrich.merged_count  > 0) enrichStatus = 'merged';
      else if (enrich.approved_count > 0) enrichStatus = 'approved';
      else if (enrich.pending_count  > 0) enrichStatus = 'pending';
      else if (enrich.total_staged   > 0) enrichStatus = 'staged';

      return {
        company_id:           c.company_id,
        company_name:         c.company_name,
        company_url:          c.company_url,
        website:              c.website,
        profile_image:        c.profile_image,
        category:             c.category,
        location:             c.location,
        profile_score:        score,
        view_count:           views,
        missing_fields:       missing,
        missing_count:        missing.length,
        enrichment_priority:  Number(c.enrichment_priority) || 0,
        enrichment_status:    enrichStatus,
        last_run_at:          enrich.last_run_at || null,
        pending_count:        Number(enrich.pending_count)  || 0,
        approved_count:       Number(enrich.approved_count) || 0,
        merged_count:         Number(enrich.merged_count)   || 0,
        live_url:             'https://app.coinpedia.org/company/' + (c.company_url || '') + '/'
      };
    });

    return res.status(200).json({
      success:   true,
      page:      page,
      limit:     limit,
      total:     total,
      pages:     Math.ceil(total / limit),
      search:    search || null,
      sort:      sort,
      companies: rows,
      duration:  ((Date.now() - t0) / 1000).toFixed(2) + 's'
    });

  } catch (err) {
    console.error('[Companies] Error:', err.message);
    return res.status(500).json({ success: false, error: err.message });
  }
};
