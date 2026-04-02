// api/bq-discover.js
// GET /api/bq-discover
// Scans INFORMATION_SCHEMA across all known datasets to find GA4 + GSC tables
// Returns real table names, row counts, and column samples

const { BigQuery } = require('@google-cloud/bigquery');

const ALLOWED_TOKENS = ['coinpedia-admin-2026', 'coinpedia-team-2026'];
const PROJECT = 'for-ga4-bitquery-new';

// One client per region where datasets live
const clients = {
  US:           new BigQuery({ projectId: PROJECT }),
  'us-central1':new BigQuery({ projectId: PROJECT, location: 'us-central1' }),
  'europe-west3':new BigQuery({ projectId: PROJECT, location: 'europe-west3' }),
};

// All known datasets from session context
const DATASETS = [
  { id: 'qd_cp_app_events',   region: 'US' },
  { id: 'cp_wp_bigquery',     region: 'us-central1' },
  { id: 'matomo_export',      region: 'europe-west3' },
  // GA4 raw export sometimes lands in analytics_* dataset
  { id: 'analytics_',         region: 'us-central1' },   // wildcard — skipped if not found
];

module.exports = async (req, res) => {
  const auth  = req.headers.authorization || '';
  const token = auth.replace('Bearer ', '').trim();
  if (!ALLOWED_TOKENS.includes(token)) return res.status(401).json({ error: 'Unauthorized' });

  const results = {};

  for (const ds of DATASETS) {
    const bq = clients[ds.region];
    try {
      // 1. List all tables in this dataset
      const [tablesRows] = await bq.query({
        useLegacySql: false,
        query: `
          SELECT
            table_name,
            table_type,
            TIMESTAMP_MILLIS(creation_time) AS created,
            row_count,
            size_bytes
          FROM \`${PROJECT}.${ds.id}.INFORMATION_SCHEMA.TABLES\`
          ORDER BY row_count DESC NULLS LAST
        `,
      });

      results[ds.id] = { region: ds.region, tables: [] };

      for (const row of tablesRows) {
        // 2. Get column names for each table (first 20 cols)
        let columns = [];
        try {
          const [colRows] = await bq.query({
            useLegacySql: false,
            query: `
              SELECT column_name, data_type
              FROM \`${PROJECT}.${ds.id}.INFORMATION_SCHEMA.COLUMNS\`
              WHERE table_name = '${row.table_name.replace(/'/g,"''")}'
              ORDER BY ordinal_position
              LIMIT 30
            `,
          });
          columns = colRows.map(c => ({ name: c.column_name, type: c.data_type }));
        } catch (_) {}

        // 3. Get a sample row to understand data shape (for key tables only)
        let sample = null;
        const isKeyTable = /event|session|visit|search|gsc|ga4|matomo|professional|pageview/i.test(row.table_name);
        if (isKeyTable && parseInt(row.row_count || 0) > 0) {
          try {
            const [sampleRows] = await bq.query({
              useLegacySql: false,
              query: `SELECT * FROM \`${PROJECT}.${ds.id}.${row.table_name}\` LIMIT 1`,
            });
            if (sampleRows.length > 0) {
              // Truncate large fields
              sample = Object.fromEntries(
                Object.entries(sampleRows[0]).map(([k, v]) => [
                  k,
                  typeof v === 'string' && v.length > 200 ? v.substring(0, 200) + '…' : v,
                ])
              );
            }
          } catch (_) {}
        }

        results[ds.id].tables.push({
          name:       row.table_name,
          type:       row.table_type,
          row_count:  parseInt(row.row_count || 0),
          size_bytes: parseInt(row.size_bytes || 0),
          columns,
          sample,
        });
      }
    } catch (err) {
      results[ds.id] = { region: ds.region, error: err.message, tables: [] };
    }
  }

  // Tag tables by likely purpose
  for (const [dsId, ds] of Object.entries(results)) {
    if (!ds.tables) continue;
    ds.tables = ds.tables.map(t => ({
      ...t,
      likely_purpose: detectPurpose(t.name, t.columns || []),
    }));
  }

  return res.status(200).json({ project: PROJECT, datasets: results });
};

function detectPurpose(name, columns) {
  const n = name.toLowerCase();
  const cols = columns.map(c => c.name.toLowerCase()).join(',');
  if (/events_\d{8}/.test(n) || (n.includes('event') && cols.includes('event_name') && cols.includes('user_pseudo_id'))) return 'GA4_EVENTS';
  if (n.includes('searchdata') || n.includes('searchconsole') || n.includes('gsc') || (cols.includes('query') && cols.includes('clicks') && cols.includes('impressions'))) return 'GSC_DATA';
  if (n.includes('matomo') || n.includes('visit') && cols.includes('idvisitor')) return 'MATOMO';
  if (n.includes('professional')) return 'PROFESSIONALS';
  if (n.includes('company') || n.includes('companies')) return 'COMPANIES';
  if (n.includes('agent')) return 'AGENT_STAGING';
  return null;
}
