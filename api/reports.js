// api/reports.js
// Manages saved reports: create, list, get, delete

const { BigQuery } = require('@google-cloud/bigquery');

function getBigQueryClient() {
  const credentials = JSON.parse(process.env.GOOGLE_SERVICE_ACCOUNT_JSON);
  return new BigQuery({ projectId: credentials.project_id, credentials });
}

const PROJECT = 'for-ga4-bitquery-new';
const DATASET = 'app_events_mongodb';
const REPORTS_TABLE = `${PROJECT}.${DATASET}._dashboard_reports`;

async function ensureTable(bigquery) {
  const query = `
    CREATE TABLE IF NOT EXISTS \`${REPORTS_TABLE}\` (
      id STRING NOT NULL,
      name STRING NOT NULL,
      description STRING,
      sql_query STRING NOT NULL,
      category STRING DEFAULT 'General',
      created_by STRING DEFAULT 'admin',
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP(),
      updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP(),
      is_active BOOL DEFAULT TRUE,
      sort_order INT64 DEFAULT 0
    )
  `;
  try { await bigquery.query({ query, location: 'US' }); } catch (e) { /* table exists */ }
}

module.exports = async function handler(req, res) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, DELETE, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization');
  if (req.method === 'OPTIONS') return res.status(200).end();

  const authHeader = req.headers.authorization;
  const adminKey = process.env.ADMIN_API_KEY || 'coinpedia-admin-2026';
  const employeeKey = process.env.EMPLOYEE_API_KEY || 'coinpedia-team-2026';
  const isAdmin = authHeader === `Bearer ${adminKey}`;
  const isEmployee = authHeader === `Bearer ${employeeKey}` || isAdmin;

  if (!isEmployee) return res.status(401).json({ error: 'Unauthorized' });

  const bigquery = getBigQueryClient();
  await ensureTable(bigquery);

  try {
    if (req.method === 'GET') {
      const [rows] = await bigquery.query({
        query: `SELECT id, name, description, category, sql_query, created_by, created_at, sort_order
                FROM \`${REPORTS_TABLE}\` WHERE is_active = TRUE ORDER BY sort_order ASC, created_at DESC`,
        location: 'US'
      });
      return res.json({ success: true, reports: rows });
    }

    if (req.method === 'POST') {
      if (!isAdmin) return res.status(403).json({ error: 'Admin access required' });

      const { id, name, description, sql_query, category, sort_order } = req.body;
      if (!name || !sql_query) return res.status(400).json({ error: 'Name and sql_query are required' });

      const upper = sql_query.toUpperCase();
      const blocked = ['DROP ', 'DELETE ', 'TRUNCATE ', 'ALTER ', 'GRANT '];
      for (const kw of blocked) {
        if (upper.includes(kw)) return res.status(403).json({ error: `Blocked: ${kw.trim()} not allowed` });
      }

      const reportId = id || `report_${Date.now()}`;

      await bigquery.query({
        query: `
          MERGE \`${REPORTS_TABLE}\` AS target
          USING (SELECT @id AS id) AS source ON target.id = source.id
          WHEN MATCHED THEN UPDATE SET
            name = @name, description = @description, sql_query = @sql_query,
            category = @category, sort_order = @sort_order, updated_at = CURRENT_TIMESTAMP()
          WHEN NOT MATCHED THEN INSERT (id, name, description, sql_query, category, sort_order)
            VALUES (@id, @name, @description, @sql_query, @category, @sort_order)
        `,
        params: {
          id: reportId, name, description: description || '',
          sql_query, category: category || 'General',
          sort_order: sort_order || 0
        },
        location: 'US'
      });

      return res.json({ success: true, id: reportId, message: 'Report saved' });
    }

    if (req.method === 'DELETE') {
      if (!isAdmin) return res.status(403).json({ error: 'Admin access required' });
      const { id } = req.body;
      if (!id) return res.status(400).json({ error: 'Report ID required' });

      await bigquery.query({
        query: `UPDATE \`${REPORTS_TABLE}\` SET is_active = FALSE WHERE id = @id`,
        params: { id },
        location: 'US'
      });

      return res.json({ success: true, message: 'Report deleted' });
    }

  } catch (error) {
    return res.status(500).json({ success: false, error: error.message });
  }
};
