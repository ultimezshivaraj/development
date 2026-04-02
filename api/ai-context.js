/**
 * api/ai-context.js  — MODULE, not a route
 * Imported by api/ai-proxy.js
 *
 * Queries ALL QDDev_Project tables before every Claude call.
 * Returns a formatted string appended to the system prompt.
 * 4-second timeout — never blocks the user.
 *
 * ALL DATA LIVES IN QDDev_Project:
 *   projects           metadata, tech stack, team, scale
 *   schema_columns     security-risk columns
 *   security_issues    open issues by severity
 *   controller_methods auth levels, redis, notification IDs
 *   data_flows         execution flow steps
 *   work_log           recent employee work sessions
 */

const { BigQuery } = require('@google-cloud/bigquery');

const BQ_PROJECT = 'for-ga4-bitquery-new';
const BQ_DATASET = 'QDDev_Project';
const TIMEOUT_MS = 4000;

let _bq = null;
function getBQ() {
  if (_bq) return _bq;
  const json = process.env.GOOGLE_SERVICE_ACCOUNT_JSON;
  if (!json) throw new Error('GOOGLE_SERVICE_ACCOUNT_JSON not set');
  _bq = new BigQuery({ projectId: BQ_PROJECT, credentials: JSON.parse(json) });
  return _bq;
}

function withTimeout(promise) {
  return Promise.race([
    promise,
    new Promise((_, rej) =>
      setTimeout(() => rej(new Error('timeout')), TIMEOUT_MS)
    )
  ]);
}

function q(bq, query, params) {
  return withTimeout(
    bq.query({ query, params }).then(([rows]) => rows)
  );
}

async function buildContext(projectName) {
  if (!projectName || !projectName.trim()) return '';

  const bq  = getBQ();
  const pn  = projectName.trim();
  const pat = '%' + pn.substring(0, 30) + '%';

  const [snap, riskCols, issues, methods, flows, worklog] = await Promise.allSettled([

    // 1. Project snapshot
    q(bq,
      `SELECT project_name, tech_stack, team_members, environment,
              repo_url, live_url, description,
              total_files, total_tables, total_columns, last_analysed
       FROM \`${BQ_PROJECT}.${BQ_DATASET}.projects\`
       WHERE project_name = @pn
       ORDER BY last_analysed DESC LIMIT 1`,
      { pn }
    ),

    // 2. Security-risk columns
    q(bq,
      `SELECT table_name, column_name, data_type, risk_reason, table_type
       FROM \`${BQ_PROJECT}.${BQ_DATASET}.schema_columns\`
       WHERE project_name = @pn AND is_security_risk = TRUE
       ORDER BY table_name, column_name LIMIT 25`,
      { pn }
    ),

    // 3. Open security issues sorted by severity
    q(bq,
      `SELECT title, severity, file_path, status, fix_description
       FROM \`${BQ_PROJECT}.${BQ_DATASET}.security_issues\`
       WHERE project_name = @pn AND status != 'fixed'
       ORDER BY
         CASE severity
           WHEN 'critical' THEN 1 WHEN 'high'   THEN 2
           WHEN 'medium'   THEN 3 ELSE 4
         END
       LIMIT 15`,
      { pn }
    ),

    // 4. Controller methods (if populated)
    q(bq,
      `SELECT file_path, class_name, method_name, http_method,
              auth_level, uses_redis, calls_notification, notification_ids
       FROM \`${BQ_PROJECT}.${BQ_DATASET}.controller_methods\`
       WHERE project_name = @pn
       ORDER BY file_path, method_name LIMIT 50`,
      { pn }
    ),

    // 5. Data flows (if populated)
    q(bq,
      `SELECT flow_name, step_number, step_actor, step_function,
              step_db_table, step_db_operation
       FROM \`${BQ_PROJECT}.${BQ_DATASET}.data_flows\`
       WHERE project_name = @pn
       ORDER BY flow_name, step_number LIMIT 60`,
      { pn }
    ),

    // 6. Recent work sessions — directly from QDDev_Project.work_log
    q(bq,
      `SELECT task_title, task_category, time_spent, employee_name, logged_at
       FROM \`${BQ_PROJECT}.${BQ_DATASET}.work_log\`
       WHERE LOWER(module) LIKE LOWER(@pat)
       ORDER BY logged_at DESC LIMIT 8`,
      { pat }
    ),

  ]);

  // ── Build context string ──────────────────────────────────
  let ctx = `\n\n=== LIVE PROJECT KNOWLEDGE (BigQuery QDDev_Project · ${new Date().toISOString().slice(0,10)}) ===\n`;

  // Project metadata
  if (snap.status === 'fulfilled' && snap.value?.length) {
    const s = snap.value[0];
    ctx += `\nPROJECT: ${s.project_name}\n`;
    if (s.environment) ctx += `Environment: ${s.environment}\n`;
    if (s.repo_url)    ctx += `Repo: ${s.repo_url}\n`;
    if (s.live_url)    ctx += `Live URL: ${s.live_url}\n`;
    if (s.description) ctx += `About: ${s.description}\n`;
    ctx += `Scale: ${s.total_files||0} files | ${s.total_tables||0} tables | ${s.total_columns||0} columns\n`;
    try {
      const stack = JSON.parse(s.tech_stack || '[]');
      if (stack.length) ctx += `Tech stack: ${stack.join(', ')}\n`;
    } catch(_) {}
    try {
      const team = JSON.parse(s.team_members || '[]');
      if (team.length) ctx += `Team: ${team.map(m => m.name+' ('+m.role+')').join(', ')}\n`;
    } catch(_) {}
    if (s.last_analysed) {
      const d = new Date(s.last_analysed.value || s.last_analysed);
      ctx += `Last analysed: ${d.toLocaleDateString('en-GB')}\n`;
    }
  }

  // Security-risk columns
  if (riskCols.status === 'fulfilled' && riskCols.value?.length) {
    ctx += `\nSECURITY RISK COLUMNS:\n`;
    riskCols.value.forEach(r =>
      ctx += `  • ${r.table_name}.${r.column_name} (${r.data_type||'?'}) [${r.table_type||'?'}] — ${r.risk_reason}\n`
    );
  }

  // Open security issues
  if (issues.status === 'fulfilled' && issues.value?.length) {
    ctx += `\nOPEN SECURITY ISSUES:\n`;
    issues.value.forEach(r => {
      ctx += `  [${(r.severity||'?').toUpperCase()}] ${r.title}`;
      if (r.file_path) ctx += ` — ${r.file_path}`;
      ctx += ` (${r.status})\n`;
    });
  }

  // Controller methods
  if (methods.status === 'fulfilled' && methods.value?.length) {
    ctx += `\nCONTROLLER METHODS (${methods.value.length} indexed):\n`;
    const byFile = {};
    methods.value.forEach(m => {
      const k = m.file_path || m.class_name || 'unknown';
      if (!byFile[k]) byFile[k] = [];
      byFile[k].push(m);
    });
    Object.entries(byFile).slice(0, 8).forEach(([file, meths]) => {
      ctx += `  ${file}: ${meths.map(m =>
        `${m.method_name}(${m.http_method||'?'}, auth:${m.auth_level||'?'}${m.uses_redis?' redis':''}${m.calls_notification?' notif:'+m.notification_ids:''})`
      ).join(', ')}\n`;
    });
  }

  // Data flows
  if (flows.status === 'fulfilled' && flows.value?.length) {
    ctx += `\nDATA FLOWS:\n`;
    const byFlow = {};
    flows.value.forEach(f => {
      if (!byFlow[f.flow_name]) byFlow[f.flow_name] = [];
      byFlow[f.flow_name].push(f);
    });
    Object.entries(byFlow).slice(0, 4).forEach(([flowName, steps]) => {
      ctx += `  Flow: ${flowName}\n`;
      steps.forEach(s =>
        ctx += `    ${s.step_number}. ${s.step_actor||'?'} → ${s.step_function||s.step_action||'?'}${s.step_db_table?' → '+s.step_db_table+' ('+s.step_db_operation+')':''}\n`
      );
    });
  }

  // Recent work sessions
  if (worklog.status === 'fulfilled' && worklog.value?.length) {
    ctx += `\nRECENT WORK SESSIONS (QDDev_Project.work_log):\n`;
    worklog.value.forEach(r => {
      const d = new Date(r.logged_at?.value || r.logged_at);
      ctx += `  ${r.task_title?.substring(0,55)} — ${r.time_spent} by ${r.employee_name} (${d.toLocaleDateString('en-GB')})\n`;
    });
  }

  ctx += `=== END LIVE CONTEXT ===\n`;
  return ctx;
}

module.exports = { buildContext };
