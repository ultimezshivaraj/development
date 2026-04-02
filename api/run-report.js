// api/run-report.js
// Executes a saved report by ID with Redis caching (Upstash REST API)
// No npm package needed — uses fetch() to talk to Upstash

const { BigQuery } = require('@google-cloud/bigquery');

function getBigQueryClient() {
  const credentials = JSON.parse(process.env.GOOGLE_SERVICE_ACCOUNT_JSON);
  return new BigQuery({ projectId: credentials.project_id, credentials });
}

const PROJECT = 'for-ga4-bitquery-new';
const DATASET = 'app_events_mongodb';

// ============================================
// UPSTASH REDIS CACHE (REST API — no npm needed)
// ============================================
const REDIS_URL = process.env.UPSTASH_REDIS_REST_URL;    // e.g., https://xxx.upstash.io
const REDIS_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN; // e.g., AXxxxx...

// Cache TTL in seconds per report category
const CACHE_TTL = {
  'Companies':            21600,  // 6 hours
  'Courses':              21600,  // 6 hours
  'Fact Check':           14400,  // 4 hours
  'Content - Categories': 14400,  // 4 hours
  'SEO - Search Console': 21600,  // 6 hours (GSC data has 2-3 day delay anyway)
  'GSC - Subdomains':     21600,  // 6 hours
  'GA4 Analytics':        10800,  // 3 hours
  'Performance':          43200,  // 12 hours
  'UX - Clarity':         43200,  // 12 hours
  'Cross-Dataset':        14400,  // 4 hours
  'Chat Analytics':       3600,   // 1 hour (most real-time)
};
const DEFAULT_TTL = 7200; // 2 hours for uncategorized

async function redisGet(key) {
  if (!REDIS_URL || !REDIS_TOKEN) return null;
  try {
    const res = await fetch(`${REDIS_URL}/get/${encodeURIComponent(key)}`, {
      headers: { Authorization: `Bearer ${REDIS_TOKEN}` }
    });
    const data = await res.json();
    if (data.result) return JSON.parse(data.result);
  } catch (e) { /* cache miss — silently continue to BigQuery */ }
  return null;
}

async function redisSet(key, value, ttlSeconds) {
  if (!REDIS_URL || !REDIS_TOKEN) return;
  try {
    await fetch(`${REDIS_URL}/set/${encodeURIComponent(key)}`, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${REDIS_TOKEN}`,
        'Content-Type': 'application/json'
      },
      body: JSON.stringify({ EX: ttlSeconds, value: JSON.stringify(value) })
    });
  } catch (e) { /* cache write failed — non-blocking */ }
}

// Alternative: use Upstash REST pipeline for set+expire
async function redisSetWithTTL(key, value, ttlSeconds) {
  if (!REDIS_URL || !REDIS_TOKEN) return;
  try {
    await fetch(`${REDIS_URL}/pipeline`, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${REDIS_TOKEN}`,
        'Content-Type': 'application/json'
      },
      body: JSON.stringify([
        ['SET', key, JSON.stringify(value)],
        ['EXPIRE', key, ttlSeconds]
      ])
    });
  } catch (e) { /* non-blocking */ }
}

// ============================================
// LOCATION DETECTION
// ============================================
function detectLocation(sql) {
  if (sql.indexOf('cp_wp_bigquery') !== -1) return 'us-central1';
  if (sql.indexOf('qd_cp_app_events') !== -1) return 'us-central1';
  if (sql.indexOf('matomo_export') !== -1) return 'europe-west3';
  return 'US';
}

// ============================================
// MAIN HANDLER
// ============================================
module.exports = async function handler(req, res) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization');
  if (req.method === 'OPTIONS') return res.status(200).end();
  if (req.method !== 'POST') return res.status(405).json({ error: 'Method not allowed' });

  const authHeader = req.headers.authorization;
  const adminKey = process.env.ADMIN_API_KEY || 'coinpedia-admin-2026';
  const employeeKey = process.env.EMPLOYEE_API_KEY || 'coinpedia-team-2026';
  if (authHeader !== `Bearer ${adminKey}` && authHeader !== `Bearer ${employeeKey}`) {
    return res.status(401).json({ error: 'Unauthorized' });
  }

  const startTime = Date.now();

  try {
    const { reportId, limit, fresh } = req.body;
    if (!reportId) return res.status(400).json({ error: 'reportId is required' });

    const effectiveLimit = parseInt(limit) || 500;
    const cacheKey = `report:${reportId}:${effectiveLimit}`;

    // ============================================
    // 1. CHECK CACHE (unless fresh=true)
    // ============================================
    if (!fresh) {
      const cached = await redisGet(cacheKey);
      if (cached) {
        const duration = ((Date.now() - startTime) / 1000).toFixed(2);
        return res.json({
          ...cached,
          duration: `${duration}s`,
          cached: true,
          cacheAge: cached.cachedAt
            ? `${Math.round((Date.now() - cached.cachedAt) / 60000)}m ago`
            : 'unknown'
        });
      }
    }

    // ============================================
    // 2. FETCH REPORT SQL FROM BIGQUERY
    // ============================================
    const bigquery = getBigQueryClient();

    const [reports] = await bigquery.query({
      query: `SELECT sql_query, name, category FROM \`${PROJECT}.${DATASET}._dashboard_reports\` WHERE id = @id AND is_active = TRUE`,
      params: { id: reportId },
      location: 'US'
    });

    if (!reports.length) return res.status(404).json({ error: 'Report not found' });

    let sqlQuery = reports[0].sql_query.trim();
    const reportName = reports[0].name;
    const reportCategory = reports[0].category || 'General';

    // Remove trailing semicolons
    if (sqlQuery.endsWith(';')) sqlQuery = sqlQuery.slice(0, -1).trim();

    // Add LIMIT if not present and no UNION
    const upper = sqlQuery.toUpperCase();
    if (effectiveLimit && upper.indexOf('UNION') === -1 && upper.indexOf('LIMIT') === -1) {
      sqlQuery += `\nLIMIT ${effectiveLimit}`;
    }

    // Detect BigQuery location
    const location = detectLocation(sqlQuery);

    // ============================================
    // 3. EXECUTE QUERY
    // ============================================
    const [rows] = await bigquery.query({
      query: sqlQuery,
      location: location,
      maximumBytesBilled: '1000000000'
    });

    const columns = rows.length > 0 ? Object.keys(rows[0]) : [];
    const duration = ((Date.now() - startTime) / 1000).toFixed(2);

    const result = {
      success: true,
      reportName,
      columns,
      rows: rows.slice(0, effectiveLimit),
      rowCount: rows.length,
      duration: `${duration}s`,
      cached: false
    };

    // ============================================
    // 4. STORE IN CACHE (non-blocking)
    // ============================================
    const ttl = CACHE_TTL[reportCategory] || DEFAULT_TTL;
    const cachePayload = { ...result, cachedAt: Date.now() };

    // Fire-and-forget — don't await, don't slow down the response
    redisSetWithTTL(cacheKey, cachePayload, ttl).catch(() => {});

    return res.json(result);

  } catch (error) {
    const duration = ((Date.now() - startTime) / 1000).toFixed(2);
    return res.status(400).json({ success: false, error: error.message, duration: `${duration}s` });
  }
};
