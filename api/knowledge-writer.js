/**
 * api/knowledge-writer.js
 * POST /api/knowledge-writer
 *
 * Receives project metadata + AI report HTML.
 * Parses the STRUCTURED_DATA comment block from report_html.
 * Writes to ALL 7 QDDev_Project tables in one transaction.
 *
 * TABLES:
 *   projects           UPSERT on project_name
 *   schema_columns     DELETE old + INSERT fresh (from uploaded JSON schema)
 *   security_issues    DELETE old + INSERT from AI-parsed issues
 *   controller_methods DELETE old + INSERT from STRUCTURED_DATA
 *   data_flows         DELETE old + INSERT from STRUCTURED_DATA
 *   devops_config      DELETE old + INSERT from STRUCTURED_DATA
 *   work_log           NOT touched here (written by work-log.js only)
 */

const { BigQuery } = require('@google-cloud/bigquery');
const crypto = require('crypto');

const BQ_PROJECT = 'for-ga4-bitquery-new';
const BQ_DATASET = 'QDDev_Project';

const SENSITIVE = [
  'password','passwd','pwd','secret','token','api_key','apikey',
  'private_key','access_token','refresh_token','auth_key',
  'recovery_email','recovery_contact','credit_card','card_number','cvv','ssn'
];

function detectTableType(name) {
  if (!name) return 'unknown';
  const n = name.toLowerCase();
  if (n.startsWith('cm_'))         return 'bq_native';
  if (n.startsWith('tbl_'))        return 'datastream_synced';
  if (n.startsWith('newultimez_')) return 'datastream_synced';
  if (n.includes('_view'))         return 'view';
  return 'mysql';
}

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
  res.setHeader('Access-Control-Allow-Methods', 'POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
}

/* ── Parse STRUCTURED_DATA comment block from report_html ── */
function parseStructuredData(html) {
  if (!html) return { controller_methods: [], data_flows: [], devops_config: [] };
  const start = html.indexOf('<!-- STRUCTURED_DATA');
  const end   = html.indexOf('STRUCTURED_DATA -->');
  if (start === -1 || end === -1) {
    console.log('[knowledge-writer] No STRUCTURED_DATA block found in report_html');
    return { controller_methods: [], data_flows: [], devops_config: [] };
  }
  const raw = html.substring(start + 20, end).trim();
  try {
    const parsed = JSON.parse(raw);
    console.log(`[knowledge-writer] Parsed STRUCTURED_DATA: ${
      (parsed.controller_methods||[]).length} controllers, ${
      (parsed.data_flows||[]).length} flow steps, ${
      (parsed.devops_config||[]).length} devops items`);
    return {
      controller_methods: Array.isArray(parsed.controller_methods) ? parsed.controller_methods : [],
      data_flows:         Array.isArray(parsed.data_flows)         ? parsed.data_flows         : [],
      devops_config:      Array.isArray(parsed.devops_config)      ? parsed.devops_config      : []
    };
  } catch (e) {
    console.error('[knowledge-writer] STRUCTURED_DATA parse error:', e.message);
    return { controller_methods: [], data_flows: [], devops_config: [] };
  }
}

/* ── Parse security issues from report_html s-security section ── */
function parseSecurityIssues(html) {
  if (!html) return [];
  const issues = [];
  // Look for table rows in the s-security section
  const secStart = html.indexOf('id="s-security"');
  const secEnd   = secStart > -1 ? html.indexOf('id="s-devops"', secStart) : -1;
  if (secStart === -1) return [];
  const secHtml = secEnd > -1 ? html.substring(secStart, secEnd) : html.substring(secStart, secStart + 30000);

  // Extract rows from .tbl tables — each row = one issue
  const rowRegex = /<tr[^>]*>([\s\S]*?)<\/tr>/gi;
  let match;
  let isFirst = true;
  while ((match = rowRegex.exec(secHtml)) !== null) {
    if (isFirst) { isFirst = false; continue; } // skip header row
    const cells = [];
    const cellRegex = /<td[^>]*>([\s\S]*?)<\/td>/gi;
    let cm;
    while ((cm = cellRegex.exec(match[1])) !== null) {
      cells.push(cm[1].replace(/<[^>]+>/g, '').trim());
    }
    if (cells.length >= 2 && cells[0]) {
      // Detect severity from badge class or content
      const rowHtml = match[1].toLowerCase();
      const sev = rowHtml.includes('b-red') || rowHtml.includes('critical') ? 'critical'
                : rowHtml.includes('b-amber') || rowHtml.includes('high')   ? 'high'
                : rowHtml.includes('medium')                                 ? 'medium' : 'low';
      issues.push({
        title:           cells[0].substring(0, 500),
        severity:        sev,
        issue_type:      cells[1] || null,
        file_path:       cells[2] || null,
        fix_description: cells[3] || null,
        fix_code:        cells[4] || null,
        effort_minutes:  parseInt(cells[5]) || null,
        status:          'open'
      });
    }
  }
  return issues;
}

module.exports = async function handler(req, res) {
  cors(res);
  if (req.method === 'OPTIONS') return res.status(200).end();
  if (req.method !== 'POST')   return res.status(405).json({ error: 'POST only' });

  const body = req.body || {};
  const projectName = (body.project_name || '').trim();
  if (!projectName) return res.status(400).json({ error: 'project_name required' });

  const bq  = getBQ();
  const ds  = bq.dataset(BQ_DATASET);
  const now = new Date();
  const html = typeof body.report_html === 'string' ? body.report_html.substring(0, 900000) : null;

  try {
    // 1. Upsert project row
    const projectId = await upsertProject(bq, ds, body, html, now);

    // 2. Schema columns (from uploaded JSON schema)
    if (Array.isArray(body.tables) && body.tables.length) {
      await replaceSchemaColumns(bq, ds, projectId, projectName, body.dataset_name || null, body.tables, now);
    }

    // 3. Parse structured data from AI report
    const structured = parseStructuredData(html);

    // 4. Security issues — from body or parsed from HTML
    const issues = Array.isArray(body.security_issues) && body.security_issues.length
      ? body.security_issues
      : parseSecurityIssues(html);
    if (issues.length) {
      await replaceSecurityIssues(bq, ds, projectId, projectName, issues, now);
    }

    // 5. Controller methods
    const methods = structured.controller_methods.length
      ? structured.controller_methods
      : (Array.isArray(body.controller_methods) ? body.controller_methods : []);
    if (methods.length) {
      await replaceControllerMethods(bq, ds, projectName, methods, now);
    }

    // 6. Data flows
    const flows = structured.data_flows.length
      ? structured.data_flows
      : (Array.isArray(body.data_flows) ? body.data_flows : []);
    if (flows.length) {
      await replaceDataFlows(bq, ds, projectName, flows, now);
    }

    // 7. DevOps config
    const devops = structured.devops_config.length
      ? structured.devops_config
      : (Array.isArray(body.devops_config) ? body.devops_config : []);
    if (devops.length) {
      await replaceDevopsConfig(bq, ds, projectName, devops, now);
    }

    console.log(`[knowledge-writer] COMPLETE: ${projectName} | id: ${projectId}`);
    return res.status(200).json({
      ok: true,
      project_id: projectId,
      saved: {
        schema_columns:     (body.tables || []).reduce((n, t) => n + (t.fields||[]).length, 0),
        security_issues:    issues.length,
        controller_methods: methods.length,
        data_flow_steps:    flows.length,
        devops_config:      devops.length
      }
    });

  } catch (err) {
    console.error('[knowledge-writer] ERROR:', err.message, err.stack);
    return res.status(200).json({ ok: false, error: err.message });
  }
};

/* ══ UPSERT PROJECT ════════════════════════════════════════ */
async function upsertProject(bq, ds, body, html, now) {
  const pn    = body.project_name;
  const stack = JSON.stringify(Array.isArray(body.tech_stack) ? body.tech_stack : []);
  const team  = JSON.stringify(Array.isArray(body.team)       ? body.team       : []);

  const [existing] = await bq.query({
    query: `SELECT project_id FROM \`${BQ_PROJECT}.${BQ_DATASET}.projects\` WHERE project_name=@pn LIMIT 1`,
    params: { pn }
  });

  const isNew = !existing.length;
  const pid   = isNew ? crypto.randomUUID() : existing[0].project_id;

  if (isNew) {
    await ds.table('projects').insert([{
      project_id:    pid,
      project_name:  pn,
      project_type:  body.project_type  || null,
      environment:   body.environment   || 'production',
      repo_url:      body.repo_url      || null,
      live_url:      body.live_url      || null,
      description:   body.description   || null,
      tech_stack:    stack,
      team_members:  team,
      analysis_focus: body.analysis_focus || null,
      priority:      body.priority || null,
      depth:         body.depth    || null,
      total_files:   Number(body.total_files)   || 0,
      total_tables:  Number(body.total_tables)  || 0,
      total_columns: Number(body.total_columns) || 0,
      report_html:   html,
      created_at:    now,
      created_by:    body.analysed_by || 'team',
      last_analysed: now
    }]);
    console.log(`[knowledge-writer] INSERT project: ${pn} | ${pid}`);
  } else {
    await bq.query({
      query: `UPDATE \`${BQ_PROJECT}.${BQ_DATASET}.projects\`
              SET last_analysed  = @ts,
                  total_files    = @tf,
                  total_tables   = @tt,
                  total_columns  = @tc,
                  tech_stack     = @stack,
                  team_members   = @team,
                  report_html    = @html,
                  description    = COALESCE(NULLIF(@desc,''), description),
                  environment    = COALESCE(NULLIF(@env,''),  environment),
                  repo_url       = COALESCE(NULLIF(@repo,''), repo_url),
                  live_url       = COALESCE(NULLIF(@url,''),  live_url),
                  analysis_focus = COALESCE(NULLIF(@focus,''),analysis_focus),
                  project_type   = COALESCE(NULLIF(@ptype,''),project_type)
              WHERE project_name = @pn`,
      params: {
        ts:   { value: now.toISOString(), type: 'TIMESTAMP' },
        tf:   Number(body.total_files)   || 0,
        tt:   Number(body.total_tables)  || 0,
        tc:   Number(body.total_columns) || 0,
        stack, team,
        html: html || '',
        desc: body.description    || '',
        env:  body.environment    || '',
        repo: body.repo_url       || '',
        url:  body.live_url       || '',
        focus:body.analysis_focus || '',
        ptype:body.project_type   || '',
        pn
      }
    });
    console.log(`[knowledge-writer] UPDATE project: ${pn} | ${pid}`);
  }
  return pid;
}

/* ══ SCHEMA COLUMNS ════════════════════════════════════════ */
async function replaceSchemaColumns(bq, ds, projectId, projectName, datasetName, tables, now) {
  await bq.query({
    query: `DELETE FROM \`${BQ_PROJECT}.${BQ_DATASET}.schema_columns\` WHERE project_name=@pn`,
    params: { pn: projectName }
  });
  const rows = [];
  for (const tbl of tables) {
    if (!tbl.name || !Array.isArray(tbl.fields)) continue;
    const ttype = detectTableType(tbl.name);
    for (const col of tbl.fields) {
      if (!col.name) continue;
      const lc   = col.name.toLowerCase();
      const risk = SENSITIVE.some(p => lc.includes(p));
      const isFk = lc.endsWith('_row_id') || (lc.endsWith('_id') && lc !== 'id');
      const isPk = lc === 'id' || lc === 'row_id' || col.is_pk === true;
      rows.push({
        project_name:     projectName,
        project_id:       projectId,
        dataset_name:     datasetName || null,
        table_name:       tbl.name,
        column_name:      col.name,
        data_type:        col.type || col.data_type || null,
        is_nullable:      col.nullable !== false,
        is_pk:            isPk,
        is_fk:            isFk,
        fk_references:    col.fk_references || null,
        is_security_risk: risk,
        risk_reason:      risk ? `Sensitive field "${col.name}" in analytics DB` : null,
        table_type:       ttype,
        ordinal_position: Number(col.ordinal_position) || 0,
        recorded_at:      now
      });
    }
  }
  for (let i = 0; i < rows.length; i += 500)
    await ds.table('schema_columns').insert(rows.slice(i, i + 500));
  console.log(`[knowledge-writer] schema_columns: ${rows.length} rows`);
}

/* ══ SECURITY ISSUES ═══════════════════════════════════════ */
async function replaceSecurityIssues(bq, ds, projectId, projectName, issues, now) {
  await bq.query({
    query: `DELETE FROM \`${BQ_PROJECT}.${BQ_DATASET}.security_issues\` WHERE project_id=@pid OR project_name=@pn`,
    params: { pid: projectId, pn: projectName }
  });
  const rows = issues.map(i => ({
    issue_id:        crypto.randomUUID(),
    project_id:      projectId,
    project_name:    projectName,
    title:           String(i.title || 'Unknown issue').substring(0, 500),
    severity:        i.severity    || 'medium',
    issue_type:      i.issue_type  || null,
    file_path:       i.file_path   || null,
    column_name:     i.column_name || null,
    fix_description: i.fix_description || null,
    fix_code:        i.fix_code        || null,
    effort_minutes:  Number(i.effort_minutes) || null,
    status:          i.status || 'open',
    fixed_at:        null,
    fixed_by:        null,
    created_at:      now
  }));
  await ds.table('security_issues').insert(rows);
  console.log(`[knowledge-writer] security_issues: ${rows.length} rows`);
}

/* ══ CONTROLLER METHODS ════════════════════════════════════ */
async function replaceControllerMethods(bq, ds, projectName, methods, now) {
  await bq.query({
    query: `DELETE FROM \`${BQ_PROJECT}.${BQ_DATASET}.controller_methods\` WHERE project_name=@pn`,
    params: { pn: projectName }
  });
  const rows = methods.map(m => ({
    project_name:         projectName,
    file_path:            m.file_path   || '',
    class_name:           m.class_name  || null,
    method_name:          m.method_name || '',
    http_method:          m.http_method || null,
    auth_level:           m.auth_level  || null,
    auth_condition:       m.auth_condition || null,
    purpose:              m.purpose     || null,
    db_tables_read:       m.db_tables_read  || null,
    db_tables_write:      m.db_tables_write || null,
    calls_notification:   Boolean(m.calls_notification),
    notification_ids:     m.notification_ids || null,
    uses_redis:           Boolean(m.uses_redis),
    redis_keys:           m.redis_keys  || null,
    has_file_upload:      Boolean(m.has_file_upload),
    is_ajax:              Boolean(m.is_ajax),
    role:                 m.role        || null,
    recorded_at:          now
  }));
  await ds.table('controller_methods').insert(rows);
  console.log(`[knowledge-writer] controller_methods: ${rows.length} rows`);
}

/* ══ DATA FLOWS ════════════════════════════════════════════ */
async function replaceDataFlows(bq, ds, projectName, flows, now) {
  await bq.query({
    query: `DELETE FROM \`${BQ_PROJECT}.${BQ_DATASET}.data_flows\` WHERE project_name=@pn`,
    params: { pn: projectName }
  });
  const rows = flows.map(f => ({
    project_name:               projectName,
    flow_name:                  f.flow_name  || '',
    flow_id:                    f.flow_id    || crypto.randomUUID(),
    step_number:                Number(f.step_number) || 0,
    step_actor:                 f.step_actor   || null,
    step_action:                f.step_action  || null,
    step_function:              f.step_function || null,
    step_db_table:              f.step_db_table || null,
    step_db_operation:          f.step_db_operation || null,
    step_triggers_notification: Boolean(f.step_triggers_notification),
    step_triggers_cache_bust:   Boolean(f.step_triggers_cache_bust),
    recorded_at:                now
  }));
  await ds.table('data_flows').insert(rows);
  console.log(`[knowledge-writer] data_flows: ${rows.length} rows`);
}

/* ══ DEVOPS CONFIG ═════════════════════════════════════════ */
async function replaceDevopsConfig(bq, ds, projectName, configs, now) {
  await bq.query({
    query: `DELETE FROM \`${BQ_PROJECT}.${BQ_DATASET}.devops_config\` WHERE project_name=@pn`,
    params: { pn: projectName }
  });
  const rows = configs.map(c => ({
    project_name:        projectName,
    component:           c.component     || '',
    failure_impact:      c.failure_impact || null,
    risk_level:          c.risk_level    || null,
    mitigation:          c.mitigation    || null,
    cache_key_pattern:   c.cache_key_pattern  || null,
    env_var_name:        c.env_var_name       || null,
    env_var_required_by: c.env_var_required_by || null,
    env_var_sensitive:   Boolean(c.env_var_sensitive),
    recorded_at:         now
  }));
  await ds.table('devops_config').insert(rows);
  console.log(`[knowledge-writer] devops_config: ${rows.length} rows`);
}
