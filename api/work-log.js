/**
 * api/work-log.js
 * POST /api/work-log
 *
 * Writes employee task work log entries to BigQuery.
 * Table: for-ga4-bitquery-new.QDDev_Project.work_log
 *
 * Called by task timers in:
 *   public/community-panel-guide.html
 *   public/project-report.html
 *
 * Request body:
 *   task_id       INT    task number
 *   task_title    STRING human-readable task description
 *   task_category STRING critical|warning|win|improvement|scalable|research
 *   employee_name STRING who did the work
 *   time_spent    STRING HH:MM:SS formatted duration
 *   duration_ms   INT    raw milliseconds
 *   module        STRING which project/panel this task belongs to
 *   logged_at     STRING ISO timestamp
 *
 * BigQuery table schema:
 *   log_id        STRING    NOT NULL  auto UUID
 *   task_id       INT64     NOT NULL
 *   task_title    STRING    NOT NULL
 *   task_category STRING    NOT NULL
 *   employee_name STRING    NOT NULL
 *   time_spent    STRING    NOT NULL  HH:MM:SS
 *   duration_ms   INT64     NOT NULL
 *   module        STRING    NOT NULL
 *   logged_at     TIMESTAMP NOT NULL
 *   created_at    TIMESTAMP NOT NULL
 *
 * Environment variables:
 *   GOOGLE_SERVICE_ACCOUNT_JSON
 */

const { BigQuery } = require('@google-cloud/bigquery');
const crypto = require('crypto');

const BQ_PROJECT = 'for-ga4-bitquery-new';
const BQ_DATASET = 'QDDev_Project';
const BQ_TABLE   = 'work_log';

let _bq = null;
function getBQ() {
  if (_bq) return _bq;
  const json = process.env.GOOGLE_SERVICE_ACCOUNT_JSON;
  if (!json) throw new Error('GOOGLE_SERVICE_ACCOUNT_JSON not set');
  _bq = new BigQuery({ projectId: BQ_PROJECT, credentials: JSON.parse(json) });
  return _bq;
}

async function ensureTable(bq) {
  const ds = bq.dataset(BQ_DATASET);
  const table = ds.table(BQ_TABLE);
  const [exists] = await table.exists();
  if (!exists) {
    await ds.createTable(BQ_TABLE, {
      schema: [
        { name: 'log_id',        type: 'STRING',    mode: 'REQUIRED' },
        { name: 'task_id',       type: 'INT64',     mode: 'REQUIRED' },
        { name: 'task_title',    type: 'STRING',    mode: 'REQUIRED' },
        { name: 'task_category', type: 'STRING',    mode: 'REQUIRED' },
        { name: 'employee_name', type: 'STRING',    mode: 'REQUIRED' },
        { name: 'time_spent',    type: 'STRING',    mode: 'REQUIRED' },
        { name: 'duration_ms',   type: 'INT64',     mode: 'REQUIRED' },
        { name: 'module',        type: 'STRING',    mode: 'REQUIRED' },
        { name: 'logged_at',     type: 'TIMESTAMP', mode: 'REQUIRED' },
        { name: 'created_at',    type: 'TIMESTAMP', mode: 'REQUIRED' },
      ],
      timePartitioning: { type: 'DAY', field: 'created_at' },
    });
    console.log(`[work-log] Created table ${BQ_DATASET}.${BQ_TABLE}`);
  }
}

function uuid() {
  return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, c => {
    const r = Math.random() * 16 | 0;
    return (c === 'x' ? r : (r & 0x3 | 0x8)).toString(16);
  });
}

module.exports = async function handler(req, res) {
  res.setHeader('Access-Control-Allow-Origin',  '*');
  res.setHeader('Access-Control-Allow-Methods', 'POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  if (req.method === 'OPTIONS') return res.status(200).end();
  if (req.method !== 'POST')   return res.status(405).json({ error: 'POST only' });

  const {
    task_id, task_title, task_category,
    employee_name, time_spent, duration_ms,
    module: taskModule, logged_at,
  } = req.body || {};

  if (!task_id || !task_title || !time_spent) {
    return res.status(400).json({ error: 'Missing required fields: task_id, task_title, time_spent' });
  }

  const row = {
    log_id:        uuid(),
    task_id:       Number(task_id),
    task_title:    String(task_title).substring(0, 500),
    task_category: String(task_category || 'unknown').substring(0, 50),
    employee_name: String(employee_name || 'unknown').substring(0, 100),
    time_spent:    String(time_spent).substring(0, 20),
    duration_ms:   Number(duration_ms) || 0,
    module:        String(taskModule || 'unknown').substring(0, 100),
    logged_at:     logged_at ? new Date(logged_at) : new Date(),
    created_at:    new Date(),
  };

  try {
    const bq = getBQ();
    await ensureTable(bq);
    await bq.dataset(BQ_DATASET).table(BQ_TABLE).insert([row]);
    console.log(`[work-log] OK: task ${task_id} (${time_spent}) by ${employee_name} — ${taskModule}`);
    return res.status(200).json({ ok: true, log_id: row.log_id });
  } catch (err) {
    console.error('[work-log] Error:', err.message);
    return res.status(200).json({ ok: false, error: err.message });
  }
};
