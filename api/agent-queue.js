// api/agent-queue.js
// Companies AI Analyst — Review Queue Endpoint
// GET /api/agent-queue
// Query params: ?section=about&status=pending&company_id=1291&limit=50

const { BigQuery } = require('@google-cloud/bigquery');

const PROJECT       = 'for-ga4-bitquery-new';
const DS_APP        = 'qd_cp_app_events';
const STAGING_TABLE = `${PROJECT}.${DS_APP}.Companies_Analyst_AGENT`;
const LOCATION      = 'us-central1';

function getBigQueryClient() {
  const credentials = JSON.parse(process.env.GOOGLE_SERVICE_ACCOUNT_JSON);
  return new BigQuery({ projectId: credentials.project_id, credentials });
}

function isAuthorized(req) {
  const adminKey    = process.env.ADMIN_API_KEY    || 'coinpedia-admin-2026';
  const employeeKey = process.env.EMPLOYEE_API_KEY || 'coinpedia-team-2026';
  const auth        = req.headers.authorization;
  return auth === `Bearer ${adminKey}` || auth === `Bearer ${employeeKey}`;
}

module.exports = async function handler(req, res) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization');
  if (req.method === 'OPTIONS') return res.status(200).end();
  if (req.method !== 'GET')    return res.status(405).json({ error: 'Method not allowed' });
  if (!isAuthorized(req))      return res.status(401).json({ error: 'Unauthorized' });

  const startTime = Date.now();

  try {
    const {
      section    = null,
      status     = 'pending',
      company_id = null,
      run_id     = null,
      limit      = '100',
      group_by   = 'company'   // company | section | run
    } = req.query;

    const bigquery    = getBigQueryClient();
    const effectiveLimit = Math.min(parseInt(limit) || 100, 500);

    // ── Build WHERE clause ─────────────────────────────────────────────────────
    const conditions = [];
    const params     = {};

    if (status && status !== 'all') {
      // Support comma-separated statuses e.g. status=pending,approved
      const statuses = status.split(',').map(s => s.trim()).filter(Boolean);
      if (statuses.length === 1) {
        conditions.push('status = @status');
        params.status = statuses[0];
      } else {
        conditions.push(`status IN UNNEST(@statuses)`);
        params.statuses = { value: statuses, type: 'STRING' };
      }
    }

    if (section) {
      const sections = section.split(',').map(s => s.trim()).filter(Boolean);
      if (sections.length === 1) {
        conditions.push('section = @section');
        params.section = sections[0];
      } else {
        conditions.push(`section IN UNNEST(@sections)`);
        params.sections = { value: sections, type: 'STRING' };
      }
    }

    if (company_id) {
      conditions.push('company_id = @company_id');
      params.company_id = company_id;
    }

    if (run_id) {
      conditions.push('run_id = @run_id');
      params.run_id = run_id;
    }

    const whereClause = conditions.length
      ? 'WHERE ' + conditions.join(' AND ')
      : '';

    // ── Run 3 queries in parallel ──────────────────────────────────────────────
    const [summaryResult, rowsResult, companySummaryResult] = await Promise.all([
      // 1. Overall summary stats
      bigquery.query({
        query: `
          SELECT
            COUNT(*)                                            AS total_rows,
            COUNTIF(status = 'pending')                        AS pending,
            COUNTIF(status = 'approved')                       AS approved,
            COUNTIF(status = 'rejected')                       AS rejected,
            COUNTIF(status = 'edited')                         AS edited,
            COUNTIF(status = 'merged')                         AS merged,
            COUNTIF(section = 'about')                         AS section_about,
            COUNTIF(section = 'details')                       AS section_details,
            COUNTIF(section = 'funding')                       AS section_funding,
            COUNTIF(section = 'team')                          AS section_team,
            COUNTIF(section = 'products')                      AS section_products,
            ROUND(AVG(confidence), 3)                          AS avg_confidence,
            COUNT(DISTINCT company_id)                         AS companies_count,
            COUNT(DISTINCT run_id)                             AS total_runs,
            MAX(created_at)                                    AS last_run_at
          FROM \`${STAGING_TABLE}\`
          ${whereClause}`,
        params,
        location: LOCATION
      }),

      // 2. Individual rows
      bigquery.query({
        query: `
          SELECT
            id,
            company_id,
            company_name,
            company_url,
            section,
            field_name,
            current_value,
            agent_value,
            TO_JSON_STRING(agent_data)     AS agent_data,
            source_url,
            source_name,
            confidence,
            status,
            reviewed_by,
            final_value,
            review_notes,
            CASE WHEN reviewed_at IS NULL THEN NULL ELSE FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%S', reviewed_at) END AS reviewed_at,
            FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%S', created_at) AS created_at,
            agent_version,
            run_id
          FROM \`${STAGING_TABLE}\`
          ${whereClause}
          ORDER BY
            company_name ASC,
            section      ASC,
            created_at   DESC
          LIMIT @limit`,
        params:   { ...params, limit: effectiveLimit },
        location: LOCATION
      }),

      // 3. Per-company summary
      bigquery.query({
        query: `
          SELECT
            company_id,
            company_name,
            company_url,
            COUNT(*)                     AS total_rows,
            COUNTIF(status = 'pending')  AS pending,
            COUNTIF(status = 'approved') AS approved,
            COUNTIF(status = 'rejected') AS rejected,
            COUNTIF(status = 'edited')   AS edited,
            COUNTIF(status = 'merged')   AS merged,
            COUNT(DISTINCT section)      AS sections_enriched,
            ROUND(AVG(confidence), 3)    AS avg_confidence,
            FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%S', MAX(created_at)) AS last_enriched_at
          FROM \`${STAGING_TABLE}\`
          ${whereClause}
          GROUP BY company_id, company_name, company_url
          ORDER BY pending DESC, company_name ASC`,
        params,
        location: LOCATION
      })
    ]);

    const summary         = summaryResult[0][0]   || {};
    const rows            = rowsResult[0]          || [];
    const companySummary  = companySummaryResult[0] || [];

    // ── Group rows by company ──────────────────────────────────────────────────
    const grouped = {};
    for (const row of rows) {
      // Parse agent_data JSON if it's a string
      if (row.agent_data) {
        try { row.agent_data = JSON.parse(row.agent_data); } catch (e) {}
      }

      if (!grouped[row.company_id]) {
        grouped[row.company_id] = {
          company_id:   row.company_id,
          company_name: row.company_name,
          company_url:  row.company_url,
          profile_url:  `https://app.coinpedia.org/company/${row.company_url || row.company_name?.toLowerCase().replace(/\s+/g, '-')}/`,
          sections:     {},
          row_count:    0,
          pending_count: 0
        };
      }

      const company = grouped[row.company_id];
      company.row_count++;
      if (row.status === 'pending') company.pending_count++;

      if (!company.sections[row.section]) {
        company.sections[row.section] = [];
      }
      company.sections[row.section].push(row);
    }

    // ── Build section-level summary ────────────────────────────────────────────
    const sectionStats = {
      about:    { total: 0, pending: 0 },
      details:  { total: 0, pending: 0 },
      funding:  { total: 0, pending: 0 },
      team:     { total: 0, pending: 0 },
      products: { total: 0, pending: 0 }
    };
    for (const row of rows) {
      if (sectionStats[row.section]) {
        sectionStats[row.section].total++;
        if (row.status === 'pending') sectionStats[row.section].pending++;
      }
    }

    const duration = ((Date.now() - startTime) / 1000).toFixed(2);

    return res.status(200).json({
      success: true,
      duration: `${duration}s`,
      filters: { section, status, company_id, run_id, limit: effectiveLimit },

      // Overall stats
      summary: {
        total_rows:       Number(summary.total_rows)       || 0,
        pending:          Number(summary.pending)          || 0,
        approved:         Number(summary.approved)         || 0,
        rejected:         Number(summary.rejected)         || 0,
        edited:           Number(summary.edited)           || 0,
        merged:           Number(summary.merged)           || 0,
        companies_count:  Number(summary.companies_count)  || 0,
        total_runs:       Number(summary.total_runs)       || 0,
        avg_confidence:   Number(summary.avg_confidence)   || 0,
        last_run_at:      summary.last_run_at              || null,
        sections: {
          about:    Number(summary.section_about)    || 0,
          details:  Number(summary.section_details)  || 0,
          funding:  Number(summary.section_funding)  || 0,
          team:     Number(summary.section_team)     || 0,
          products: Number(summary.section_products) || 0
        }
      },

      // Per-section stats
      section_stats: sectionStats,

      // Per-company breakdown
      companies: companySummary.map(c => ({
        company_id:       c.company_id,
        company_name:     c.company_name,
        company_url:      c.company_url,
        profile_url:      `https://app.coinpedia.org/company/${c.company_url || ''}/`,
        total_rows:       Number(c.total_rows)       || 0,
        pending:          Number(c.pending)          || 0,
        approved:         Number(c.approved)         || 0,
        rejected:         Number(c.rejected)         || 0,
        edited:           Number(c.edited)           || 0,
        merged:           Number(c.merged)           || 0,
        sections_enriched: Number(c.sections_enriched) || 0,
        avg_confidence:   Number(c.avg_confidence)   || 0,
        last_enriched_at: c.last_enriched_at         || null
      })),

      // Full rows grouped by company
      grouped_rows: grouped,

      // Flat rows (useful for table display)
      rows: rows
    });

  } catch (error) {
    console.error('[AgentQueue] Error:', error.message);
    return res.status(500).json({
      success:  false,
      error:    error.message,
      duration: `${((Date.now() - startTime) / 1000).toFixed(2)}s`
    });
  }
};
