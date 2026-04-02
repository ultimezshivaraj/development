/**
 * api/projects.js
 *
 * GET /api/projects                        list all projects
 * GET /api/projects?id=UUID                single project with report_html
 * GET /api/projects?tab=TABNAME&id=UUID    data for a specific tab
 *
 * tab values:
 *   schema      → schema_columns table   (Tab 4: Database)
 *   security    → security_issues table  (Tab 6: Security + Tab 8: Tasks)
 *   controllers → controller_methods table (Tab 2)
 *   flows       → data_flows table        (Tab 5)
 *   devops      → devops_config table     (Tab 7)
 */

const { BigQuery } = require('@google-cloud/bigquery');
const BQ_PROJECT = 'for-ga4-bitquery-new';
const BQ_DATASET = 'QDDev_Project';

let _bq = null;
function getBQ() {
  if (_bq) return _bq;
  const json = process.env.GOOGLE_SERVICE_ACCOUNT_JSON;
  if (!json) throw new Error('GOOGLE_SERVICE_ACCOUNT_JSON not set');
  _bq = new BigQuery({ projectId: BQ_PROJECT, credentials: JSON.parse(json) });
  return _bq;
}

function cors(res) {
  res.setHeader('Access-Control-Allow-Origin',  '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
}

// Helper: get project_name from project_id
async function getProjectName(bq, id) {
  const [rows] = await bq.query({
    query: `SELECT project_name FROM \`${BQ_PROJECT}.${BQ_DATASET}.projects\` WHERE project_id=@id LIMIT 1`,
    params: { id }
  });
  return rows.length ? rows[0].project_name : null;
}

module.exports = async function handler(req, res) {
  cors(res);
  if (req.method === 'OPTIONS') return res.status(200).end();
  if (req.method !== 'GET')    return res.status(405).json({ error: 'GET only' });

  const bq = getBQ();
  const { id, tab, issues, schema } = req.query;

  try {

    // ── Legacy compat: ?issues=1&id= (same as ?tab=security&id=)
    if (issues === '1' && id) {
      const [rows] = await bq.query({
        query: `SELECT issue_id, title, severity, issue_type, file_path,
                       column_name, fix_description, fix_code, effort_minutes,
                       status, fixed_at, fixed_by, created_at
                FROM \`${BQ_PROJECT}.${BQ_DATASET}.security_issues\`
                WHERE project_id=@id
                ORDER BY CASE severity WHEN 'critical' THEN 1 WHEN 'high' THEN 2
                  WHEN 'medium' THEN 3 ELSE 4 END, created_at DESC LIMIT 50`,
        params: { id }
      });
      return res.status(200).json({ issues: rows });
    }

    // ── Tab-specific data endpoints ─────────────────────────────
    if (tab && id) {
      const pn = await getProjectName(bq, id);
      if (!pn) return res.status(404).json({ error: 'Project not found' });

      // Tab 4: Database — schema_columns
      if (tab === 'schema') {
        const [rows] = await bq.query({
          query: `SELECT table_name, column_name, data_type, is_nullable,
                         is_pk, is_fk, fk_references, is_security_risk,
                         risk_reason, table_type, ordinal_position
                  FROM \`${BQ_PROJECT}.${BQ_DATASET}.schema_columns\`
                  WHERE project_name=@pn
                  ORDER BY table_name, ordinal_position LIMIT 1000`,
          params: { pn }
        });
        return res.status(200).json({ columns: rows, project_name: pn });
      }

      // Tab 6 + Tab 8: Security issues
      if (tab === 'security') {
        const [rows] = await bq.query({
          query: `SELECT issue_id, title, severity, issue_type, file_path,
                         column_name, fix_description, fix_code, effort_minutes, status
                  FROM \`${BQ_PROJECT}.${BQ_DATASET}.security_issues\`
                  WHERE project_id=@id AND status != 'fixed'
                  ORDER BY CASE severity WHEN 'critical' THEN 1 WHEN 'high' THEN 2
                    WHEN 'medium' THEN 3 ELSE 4 END LIMIT 50`,
          params: { id }
        });
        return res.status(200).json({ issues: rows, project_name: pn });
      }

      // Tab 2: Controllers
      if (tab === 'controllers') {
        const [rows] = await bq.query({
          query: `SELECT file_path, class_name, method_name, http_method,
                         auth_level, auth_condition, purpose,
                         db_tables_read, db_tables_write,
                         calls_notification, notification_ids,
                         uses_redis, redis_keys, has_file_upload, is_ajax, role
                  FROM \`${BQ_PROJECT}.${BQ_DATASET}.controller_methods\`
                  WHERE project_name=@pn
                  ORDER BY file_path, method_name LIMIT 200`,
          params: { pn }
        });
        return res.status(200).json({ controllers: rows, project_name: pn });
      }

      // Tab 5: Data Flows
      if (tab === 'flows') {
        const [rows] = await bq.query({
          query: `SELECT flow_id, flow_name, step_number, step_actor,
                         step_action, step_function, step_db_table,
                         step_db_operation, step_triggers_notification,
                         step_triggers_cache_bust
                  FROM \`${BQ_PROJECT}.${BQ_DATASET}.data_flows\`
                  WHERE project_name=@pn
                  ORDER BY flow_name, step_number LIMIT 500`,
          params: { pn }
        });
        return res.status(200).json({ flows: rows, project_name: pn });
      }

      // Tab 7: DevOps
      if (tab === 'devops') {
        const [rows] = await bq.query({
          query: `SELECT component, failure_impact, risk_level, mitigation,
                         cache_key_pattern, env_var_name,
                         env_var_required_by, env_var_sensitive
                  FROM \`${BQ_PROJECT}.${BQ_DATASET}.devops_config\`
                  WHERE project_name=@pn
                  ORDER BY CASE risk_level WHEN 'critical' THEN 1 WHEN 'high' THEN 2
                    WHEN 'medium' THEN 3 ELSE 4 END LIMIT 100`,
          params: { pn }
        });
        return res.status(200).json({ devops: rows, project_name: pn });
      }

      return res.status(400).json({ error: 'Unknown tab: ' + tab });
    }

    // ── Single project with full report_html ────────────────────
    if (id) {
      const [rows] = await bq.query({
        query: `SELECT project_id, project_name, project_type, environment,
                       repo_url, live_url, description,
                       tech_stack, team_members, analysis_focus,
                       priority, depth,
                       total_files, total_tables, total_columns,
                       report_html, created_at, created_by, last_analysed
                FROM \`${BQ_PROJECT}.${BQ_DATASET}.projects\`
                WHERE project_id=@id LIMIT 1`,
        params: { id }
      });
      if (!rows.length) return res.status(404).json({ error: 'Project not found', id });
      return res.status(200).json(rows[0]);
    }

    // ── All projects list ────────────────────────────────────────
    const [rows] = await bq.query(`
      SELECT project_id, project_name, project_type, environment,
             repo_url, live_url, description, tech_stack, team_members,
             total_files, total_tables, total_columns,
             created_at, created_by, last_analysed
      FROM \`${BQ_PROJECT}.${BQ_DATASET}.projects\`
      ORDER BY last_analysed DESC LIMIT 100
    `);
    return res.status(200).json(rows);

  } catch (err) {
    console.error('[projects] Error:', err.message);
    return res.status(500).json({ error: err.message });
  }
};
