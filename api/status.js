// api/status.js
// Employee status tracking: update what was done, expected outcome, status

const { BigQuery } = require('@google-cloud/bigquery');

function getBigQueryClient() {
  const credentials = JSON.parse(process.env.GOOGLE_SERVICE_ACCOUNT_JSON);
  return new BigQuery({ projectId: credentials.project_id, credentials });
}

const PROJECT = 'for-ga4-bitquery-new';
const DATASET = 'app_events_mongodb';
const STATUS_TABLE = `${PROJECT}.${DATASET}._dashboard_status`;

async function ensureTable(bigquery) {
  const query = `
    CREATE TABLE IF NOT EXISTS \`${STATUS_TABLE}\` (
      id STRING NOT NULL,
      report_id STRING NOT NULL,
      employee_name STRING NOT NULL,
      status STRING DEFAULT 'pending',
      action_taken STRING,
      expected_outcome STRING,
      notes STRING,
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP(),
      updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
    )
  `;
  try { await bigquery.query({ query, location: 'US' }); } catch (e) { /* exists */ }
}

module.exports = async function handler(req, res) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization');
  if (req.method === 'OPTIONS') return res.status(200).end();

  const authHeader = req.headers.authorization;
  const adminKey = process.env.ADMIN_API_KEY || 'coinpedia-admin-2026';
  const employeeKey = process.env.EMPLOYEE_API_KEY || 'coinpedia-team-2026';
  if (authHeader !== `Bearer ${adminKey}` && authHeader !== `Bearer ${employeeKey}`) {
    return res.status(401).json({ error: 'Unauthorized' });
  }

  const bigquery = getBigQueryClient();
  await ensureTable(bigquery);

  try {
    // GET: List all status updates (optionally filter by report_id)
    if (req.method === 'GET') {
      const reportId = req.query?.reportId || null;
      let query = `SELECT * FROM \`${STATUS_TABLE}\` `;
      const params = {};

      if (reportId) {
        query += `WHERE report_id = @reportId `;
        params.reportId = reportId;
      }

      query += `ORDER BY updated_at DESC LIMIT 200`;

      const [rows] = await bigquery.query({ query, params, location: 'US' });
      return res.json({ success: true, updates: rows });
    }

    // POST: Add or update status
    if (req.method === 'POST') {
      const { report_id, employee_name, status, action_taken, expected_outcome, notes } = req.body;

      if (!report_id || !employee_name) {
        return res.status(400).json({ error: 'report_id and employee_name are required' });
      }

      const validStatuses = ['pending', 'in_progress', 'done', 'needs_review', 'blocked'];
      if (status && !validStatuses.includes(status)) {
        return res.status(400).json({ error: `Invalid status. Use: ${validStatuses.join(', ')}` });
      }

      const updateId = `status_${Date.now()}`;

      await bigquery.query({
        query: `
          INSERT INTO \`${STATUS_TABLE}\` (id, report_id, employee_name, status, action_taken, expected_outcome, notes)
          VALUES (@id, @report_id, @employee_name, @status, @action_taken, @expected_outcome, @notes)
        `,
        params: {
          id: updateId,
          report_id,
          employee_name,
          status: status || 'in_progress',
          action_taken: action_taken || '',
          expected_outcome: expected_outcome || '',
          notes: notes || ''
        },
        location: 'US'
      });

      return res.json({ success: true, id: updateId, message: 'Status updated' });
    }

  } catch (error) {
    return res.status(500).json({ success: false, error: error.message });
  }
};
