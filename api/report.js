// api/report.js
// Raw SQL executor - supports US, us-central1, europe-west3

const { BigQuery } = require('@google-cloud/bigquery');

function getBigQueryClient() {
  const credentials = JSON.parse(process.env.GOOGLE_SERVICE_ACCOUNT_JSON);
  return new BigQuery({ projectId: credentials.project_id, credentials });
}

function detectLocation(sql) {
  if (sql.indexOf('cp_wp_bigquery') !== -1) return 'us-central1';
  if (sql.indexOf('qd_cp_app_events') !== -1) return 'us-central1';
  if (sql.indexOf('matomo_export') !== -1) return 'europe-west3';
  return 'US';
}

module.exports = async function handler(req, res) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization');
  if (req.method === 'OPTIONS') return res.status(200).end();
  if (req.method !== 'POST') return res.status(405).json({ error: 'Method not allowed' });

  var authHeader = req.headers.authorization;
  var reportKey = process.env.REPORT_API_KEY || 'coinpedia-report-2026';
  var adminKey = process.env.ADMIN_API_KEY || 'coinpedia-admin-2026';
  if (authHeader !== 'Bearer ' + reportKey && authHeader !== 'Bearer ' + adminKey) {
    return res.status(401).json({ error: 'Unauthorized' });
  }

  var startTime = Date.now();

  try {
    var query = req.body.query;
    var limit = req.body.limit;
    if (!query || typeof query !== 'string') return res.status(400).json({ error: 'Query is required' });

    var upper = query.toUpperCase().trim();
    var blocked = ['DROP ', 'DELETE ', 'TRUNCATE ', 'ALTER ', 'GRANT ', 'REVOKE '];
    for (var i = 0; i < blocked.length; i++) {
      if (upper.indexOf(blocked[i]) !== -1) return res.status(403).json({ error: 'Blocked: ' + blocked[i].trim() });
    }

    var bigquery = getBigQueryClient();
    var finalQuery = query.trim();
    if (limit && upper.indexOf('LIMIT') === -1 && upper.indexOf('UNION') === -1) {
      finalQuery += '\nLIMIT ' + (parseInt(limit) || 100);
    }

    var location = detectLocation(finalQuery);

    var [rows] = await bigquery.query({ query: finalQuery, location: location, maximumBytesBilled: '5000000000' });
    var duration = ((Date.now() - startTime) / 1000).toFixed(2);
    var columns = rows.length > 0 ? Object.keys(rows[0]) : [];

    return res.json({ success: true, columns: columns, rows: rows.slice(0, parseInt(limit) || 1000), rowCount: rows.length, duration: duration + 's', query: finalQuery });
  } catch (error) {
    var duration = ((Date.now() - startTime) / 1000).toFixed(2);
    return res.status(400).json({ success: false, error: error.message, duration: duration + 's' });
  }
};
