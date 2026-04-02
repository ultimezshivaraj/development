// api/agent-review.js
// Companies AI Analyst — Review Actions
// POST /api/agent-review
// Actions: approve | reject | edit | bulk_approve | bulk_reject | reset

const { BigQuery } = require('@google-cloud/bigquery');

const PROJECT       = 'for-ga4-bitquery-new';
const DS_APP        = 'qd_cp_app_events';
const STAGING_TABLE = PROJECT + '.' + DS_APP + '.Companies_Analyst_AGENT';
const LOCATION      = 'us-central1';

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
  res.setHeader('Access-Control-Allow-Methods', 'POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization');
  if (req.method === 'OPTIONS') return res.status(200).end();
  if (req.method !== 'POST')   return res.status(405).json({ error: 'Method not allowed' });
  if (!isAuthorized(req))      return res.status(401).json({ error: 'Unauthorized' });

  var t0 = Date.now();

  try {
    var body         = req.body;
    var action       = body.action;
    var id           = body.id           || null;
    var ids          = body.ids          || null;
    var company_id   = body.company_id   || null;
    var section      = body.section      || null;
    var reviewed_by  = body.reviewed_by  || 'Admin';
    var final_value  = body.final_value  || null;
    var review_notes = body.review_notes || null;

    if (!action) {
      return res.status(400).json({
        error: 'action is required',
        valid: ['approve','reject','edit','bulk_approve','bulk_reject','reset']
      });
    }

    var bq = getBQ();
    var result;

    if (action === 'approve') {
      if (!id) return res.status(400).json({ error: 'id required' });
      result = await updateRows(bq, [id], 'approved', reviewed_by, null, null);

    } else if (action === 'reject') {
      if (!id) return res.status(400).json({ error: 'id required' });
      result = await updateRows(bq, [id], 'rejected', reviewed_by, review_notes, null);

    } else if (action === 'edit') {
      if (!id)          return res.status(400).json({ error: 'id required' });
      if (!final_value) return res.status(400).json({ error: 'final_value required' });
      result = await updateRows(bq, [id], 'edited', reviewed_by, review_notes, final_value);

    } else if (action === 'bulk_approve') {
      if (company_id) {
        result = await updateByCompany(bq, company_id, section, 'approved', reviewed_by, null, null);
      } else if (ids && ids.length) {
        result = await updateRows(bq, ids, 'approved', reviewed_by, null, null);
      } else {
        return res.status(400).json({ error: 'ids or company_id required' });
      }

    } else if (action === 'bulk_reject') {
      if (company_id) {
        result = await updateByCompany(bq, company_id, section, 'rejected', reviewed_by, review_notes, null);
      } else if (ids && ids.length) {
        result = await updateRows(bq, ids, 'rejected', reviewed_by, review_notes, null);
      } else {
        return res.status(400).json({ error: 'ids or company_id required' });
      }

    } else if (action === 'reset') {
      var resetIds = id ? [id] : ids;
      if (!resetIds || !resetIds.length) return res.status(400).json({ error: 'id or ids required' });
      result = await updateRows(bq, resetIds, 'pending', null, null, null);

    } else {
      return res.status(400).json({ error: 'Unknown action: ' + action });
    }

    return res.status(200).json({
      success:      true,
      action:       action,
      rows_updated: result.rows_updated,
      reviewed_by:  reviewed_by,
      duration:     ((Date.now() - t0) / 1000).toFixed(2) + 's'
    });

  } catch (err) {
    console.error('[AgentReview] Error:', err.message);
    return res.status(500).json({ success: false, error: err.message });
  }
};

// ── Update specific rows by ID ─────────────────────────────────────────────────
function esc(v) {
  if (v == null) return 'NULL';
  return "'" + String(v).replace(/'/g, "''") + "'";
}

async function updateRows(bq, ids, status, reviewed_by, review_notes, final_value) {
  if (!ids || ids.length === 0) return { rows_updated: 0 };

  var idList = ids.map(function(i) { return "'" + String(i).replace(/'/g, "''") + "'"; }).join(',');
  var rvAt   = status === 'pending' ? 'NULL' : 'CURRENT_TIMESTAMP()';

  var query = 'UPDATE `' + STAGING_TABLE + '`'
    + ' SET status       = ' + esc(status)
    + ',    reviewed_by  = ' + esc(reviewed_by)
    + ',    reviewed_at  = ' + rvAt
    + ',    review_notes = ' + esc(review_notes)
    + ',    final_value  = ' + esc(final_value)
    + " WHERE id IN (" + idList + ")"
    + "   AND status != 'merged'";

  var job = await bq.createQueryJob({ query: query, location: LOCATION });
  var queryResult = await job[0].getQueryResults({ maxResults: 0 });
  var meta = queryResult[2];

  return {
    rows_updated: Number((meta && meta.statistics && meta.statistics.numDmlAffectedRows) || ids.length)
  };
}

// ── Update all pending rows for a company ─────────────────────────────────────
async function updateByCompany(bq, company_id, section, status, reviewed_by, review_notes, final_value) {
  var secClause = section ? ("AND section = '" + section.replace(/'/g,"''") + "'") : '';

  var query = 'UPDATE `' + STAGING_TABLE + '`'
    + ' SET status       = ' + esc(status)
    + ',    reviewed_by  = ' + esc(reviewed_by)
    + ',    reviewed_at  = CURRENT_TIMESTAMP()'
    + ',    review_notes = ' + esc(review_notes)
    + ',    final_value  = ' + esc(final_value)
    + " WHERE company_id = '" + company_id.replace(/'/g,"''") + "'"
    + ' ' + secClause
    + " AND status NOT IN ('merged', '" + status + "')";

  var job = await bq.createQueryJob({ query: query, location: LOCATION });
  var queryResult = await job[0].getQueryResults({ maxResults: 0 });
  var meta = queryResult[2];

  return {
    rows_updated: Number((meta && meta.statistics && meta.statistics.numDmlAffectedRows) || 0)
  };
}
