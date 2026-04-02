// api/analytics.js
// Unified analytics endpoint — routes to GA4, GSC, or Matomo BigQuery exports
//
// GET /api/analytics/ga4?days=28
// GET /api/analytics/gsc?days=28&domain=all
// GET /api/analytics/matomo?days=28
//
// Auth: Bearer coinpedia-admin-2026 | coinpedia-team-2026

const { BigQuery } = require('@google-cloud/bigquery');

const ALLOWED_TOKENS = ['coinpedia-admin-2026', 'coinpedia-team-2026'];

// ── BQ clients per region ──────────────────────────────
const bqUS      = new BigQuery({ projectId: 'for-ga4-bitquery-new' });
const bqEU      = new BigQuery({ projectId: 'for-ga4-bitquery-new', location: 'europe-west3' });
const bqCenter  = new BigQuery({ projectId: 'for-ga4-bitquery-new', location: 'us-central1' });

// ── Dataset refs ────────────────────────────────────────
// GA4 is exported to cp_wp_bigquery (us-central1), table name: events_YYYYMMDD
// GSC is exported to app_events_mongodb (US) — table: searchconsole_* or similar
// Matomo export lands in matomo_export (europe-west3)
//
// ⚠️  Table names below are best-guesses from session context.
//     Run INFORMATION_SCHEMA.TABLES queries to confirm exact names.
const GA4_DATASET   = 'cp_wp_bigquery';
const GSC_DATASET   = 'app_events_mongodb';   // adjust if GSC lands elsewhere
const MATOMO_DATASET= 'matomo_export';

// GA4 event table pattern: events_YYYYMMDD (standard GA4 BigQuery export)
// GSC table pattern: searchconsole_data or similar

module.exports = async (req, res) => {
  /* ── Auth ─────────────────────────────────────────── */
  const auth  = req.headers.authorization || '';
  const token = auth.replace('Bearer ', '').trim();
  if (!ALLOWED_TOKENS.includes(token)) return res.status(401).json({ error: 'Unauthorized' });

  /* ── Route ────────────────────────────────────────── */
  const route = req.url.split('?')[0].replace('/api/analytics/', '').replace('/api/analytics', '');
  const days  = Math.min(180, Math.max(1, parseInt(req.query.days || '28')));

  if (route === '/ga4'    || route === 'ga4')    return handleGA4(req, res, days);
  if (route === '/gsc'    || route === 'gsc')    return handleGSC(req, res, days);
  if (route === '/matomo' || route === 'matomo') return handleMatomo(req, res, days);

  return res.status(404).json({ error: 'Unknown analytics route. Use /ga4, /gsc, or /matomo' });
};

/* ═══════════════════════════════════════════════════════
   GA4
   Source: BigQuery export from Google Analytics 4
   Dataset: cp_wp_bigquery (us-central1)
   Tables:  events_YYYYMMDD (one per day, standard GA4 export format)
═══════════════════════════════════════════════════════ */
async function handleGA4(req, res, days) {
  const proj = `for-ga4-bitquery-new.${GA4_DATASET}`;

  // GA4 exports use _TABLE_SUFFIX pattern — query across date-sharded tables
  // Dates for current period and previous period
  const endDate   = fmtDate(new Date());
  const startDate = fmtDate(daysAgo(days));
  const prevEnd   = fmtDate(daysAgo(days + 1));
  const prevStart = fmtDate(daysAgo(days * 2));

  const statsQuery = `
    WITH current AS (
      SELECT
        COUNT(DISTINCT user_pseudo_id)                                       AS users,
        COUNT(DISTINCT CONCAT(user_pseudo_id, ga_session_id.value))         AS sessions,
        COUNTIF(event_name = 'page_view')                                    AS pageviews,
        AVG(IF(event_name='session_start',
          CAST((SELECT value.int_value FROM UNNEST(event_params) WHERE key='engagement_time_msec') AS INT64)/1000,
          NULL))                                                              AS avg_session_sec,
        SAFE_DIVIDE(
          COUNTIF((SELECT value.string_value FROM UNNEST(event_params) WHERE key='session_engaged')='0'),
          COUNT(DISTINCT CONCAT(user_pseudo_id, ga_session_id.value))
        )                                                                     AS bounce_rate
      FROM \`${proj}.events_*\`
      CROSS JOIN UNNEST(event_params) AS ga_session_id
        WITH OFFSET
      WHERE ga_session_id.key = 'ga_session_id'
        AND _TABLE_SUFFIX BETWEEN '${startDate.replace(/-/g,'')}' AND '${endDate.replace(/-/g,'')}'
    ),
    previous AS (
      SELECT
        COUNT(DISTINCT user_pseudo_id) AS prev_users,
        COUNT(DISTINCT CONCAT(user_pseudo_id, ga_session_id.value)) AS prev_sessions
      FROM \`${proj}.events_*\`
      CROSS JOIN UNNEST(event_params) AS ga_session_id WITH OFFSET
      WHERE ga_session_id.key = 'ga_session_id'
        AND _TABLE_SUFFIX BETWEEN '${prevStart.replace(/-/g,'')}' AND '${prevEnd.replace(/-/g,'')}'
    )
    SELECT c.*, p.prev_users, p.prev_sessions
    FROM current c, previous p
  `;

  const dailyQuery = `
    SELECT
      PARSE_DATE('%Y%m%d', _TABLE_SUFFIX)                                AS date,
      COUNT(DISTINCT user_pseudo_id)                                      AS users,
      COUNT(DISTINCT CONCAT(user_pseudo_id, ga_session_id.value))        AS sessions
    FROM \`${proj}.events_*\`
    CROSS JOIN UNNEST(event_params) AS ga_session_id WITH OFFSET
    WHERE ga_session_id.key = 'ga_session_id'
      AND _TABLE_SUFFIX BETWEEN '${startDate.replace(/-/g,'')}' AND '${endDate.replace(/-/g,'')}'
    GROUP BY 1 ORDER BY 1
  `;

  const channelQuery = `
    SELECT
      COALESCE(traffic_source.medium, '(none)') AS channel,
      COUNT(DISTINCT user_pseudo_id)             AS users
    FROM \`${proj}.events_*\`
    WHERE event_name = 'session_start'
      AND _TABLE_SUFFIX BETWEEN '${startDate.replace(/-/g,'')}' AND '${endDate.replace(/-/g,'')}'
    GROUP BY 1 ORDER BY 2 DESC LIMIT 8
  `;

  const deviceQuery = `
    SELECT
      device.category AS device,
      COUNT(DISTINCT CONCAT(user_pseudo_id, ga_session_id.value)) AS sessions
    FROM \`${proj}.events_*\`
    CROSS JOIN UNNEST(event_params) AS ga_session_id WITH OFFSET
    WHERE ga_session_id.key = 'ga_session_id'
      AND _TABLE_SUFFIX BETWEEN '${startDate.replace(/-/g,'')}' AND '${endDate.replace(/-/g,'')}'
    GROUP BY 1 ORDER BY 2 DESC
  `;

  const pagesQuery = `
    SELECT
      (SELECT value.string_value FROM UNNEST(event_params) WHERE key='page_location') AS page,
      COUNT(*)                                                AS views,
      COUNT(DISTINCT user_pseudo_id)                         AS users,
      AVG(CAST(
        (SELECT value.int_value FROM UNNEST(event_params) WHERE key='engagement_time_msec')
        AS INT64)/1000)                                       AS avg_time
    FROM \`${proj}.events_*\`
    WHERE event_name = 'page_view'
      AND _TABLE_SUFFIX BETWEEN '${startDate.replace(/-/g,'')}' AND '${endDate.replace(/-/g,'')}'
    GROUP BY 1 HAVING page IS NOT NULL
    ORDER BY 2 DESC LIMIT 20
  `;

  const countriesQuery = `
    SELECT
      geo.country  AS country,
      COUNT(DISTINCT user_pseudo_id) AS users,
      COUNT(DISTINCT CONCAT(user_pseudo_id, ga_session_id.value)) AS sessions
    FROM \`${proj}.events_*\`
    CROSS JOIN UNNEST(event_params) AS ga_session_id WITH OFFSET
    WHERE ga_session_id.key = 'ga_session_id'
      AND event_name = 'session_start'
      AND _TABLE_SUFFIX BETWEEN '${startDate.replace(/-/g,'')}' AND '${endDate.replace(/-/g,'')}'
    GROUP BY 1 HAVING country IS NOT NULL AND country != ''
    ORDER BY 2 DESC LIMIT 10
  `;

  try {
    const [statsR, dailyR, channelR, deviceR, pagesR, countriesR] = await Promise.allSettled([
      bqCenter.query({ query: statsQuery,    useLegacySql: false }),
      bqCenter.query({ query: dailyQuery,    useLegacySql: false }),
      bqCenter.query({ query: channelQuery,  useLegacySql: false }),
      bqCenter.query({ query: deviceQuery,   useLegacySql: false }),
      bqCenter.query({ query: pagesQuery,    useLegacySql: false }),
      bqCenter.query({ query: countriesQuery,useLegacySql: false }),
    ]);

    const ok = r => r.status === 'fulfilled' ? r.value[0] : [];

    const statsRow = ok(statsR)[0] || {};
    return res.status(200).json({
      stats: {
        users:           parseInt(statsRow.users       || 0),
        sessions:        parseInt(statsRow.sessions    || 0),
        pageviews:       parseInt(statsRow.pageviews   || 0),
        avg_session_sec: Math.round(parseFloat(statsRow.avg_session_sec || 0)),
        bounce_rate:     parseFloat(statsRow.bounce_rate || 0),
        prev_users:      parseInt(statsRow.prev_users  || 0),
        prev_sessions:   parseInt(statsRow.prev_sessions|| 0),
      },
      daily: ok(dailyR).map(r=>({
        date:     r.date?.value || String(r.date),
        users:    parseInt(r.users    || 0),
        sessions: parseInt(r.sessions || 0),
      })),
      channels:  ok(channelR).map(r=>({ channel:r.channel, users:parseInt(r.users||0) })),
      devices:   ok(deviceR).map(r=>({ device:r.device,   sessions:parseInt(r.sessions||0) })),
      top_pages: ok(pagesR).map(r=>({
        page:     stripOrigin(r.page),
        views:    parseInt(r.views    || 0),
        users:    parseInt(r.users    || 0),
        avg_time: Math.round(parseFloat(r.avg_time || 0)),
      })),
      countries: ok(countriesR).map(r=>({
        country:  r.country,
        users:    parseInt(r.users    || 0),
        sessions: parseInt(r.sessions || 0),
      })),
    });
  } catch (err) {
    console.error('[analytics/ga4] error:', err.message);
    return res.status(500).json({ error: err.message });
  }
}

/* ═══════════════════════════════════════════════════════
   GSC (Google Search Console)
   Source: Search Console BigQuery export
   Dataset: app_events_mongodb (US) — adjust to wherever GSC is exported
   Typical table: searchconsole_* or gsc_* depending on connector
   
   If using the official GSC → BigQuery connector, the table is:
   searchdata_site_impression (one row per date+query+page+country+device)
═══════════════════════════════════════════════════════ */
async function handleGSC(req, res, days) {
  const domain = (req.query.domain || 'all').trim();
  const proj   = `for-ga4-bitquery-new.${GSC_DATASET}`;

  const endDate   = fmtDate(new Date());
  const startDate = fmtDate(daysAgo(days));
  const prevEnd   = fmtDate(daysAgo(days + 1));
  const prevStart = fmtDate(daysAgo(days * 2));

  // Domain filter — matches site property in GSC export
  // GSC exports use 'data_date' and 'site_url' columns
  const domainFilter = domain !== 'all'
    ? `AND site_url LIKE '%${domain.replace(/'/g,"''")}%'`
    : '';

  // ⚠️  Adjust table name to match your actual GSC BQ export table
  const GSC_TABLE = `\`${proj}.searchdata_site_impression\``;

  const statsQuery = `
    WITH cur AS (
      SELECT
        SUM(clicks)      AS clicks,
        SUM(impressions) AS impressions,
        SAFE_DIVIDE(SUM(clicks), SUM(impressions)) AS ctr,
        SAFE_DIVIDE(SUM(position * impressions), SUM(impressions)) AS avg_position
      FROM ${GSC_TABLE}
      WHERE data_date BETWEEN '${startDate}' AND '${endDate}' ${domainFilter}
    ),
    prev AS (
      SELECT SUM(clicks) AS prev_clicks, SUM(impressions) AS prev_impressions
      FROM ${GSC_TABLE}
      WHERE data_date BETWEEN '${prevStart}' AND '${prevEnd}' ${domainFilter}
    )
    SELECT c.*, p.prev_clicks, p.prev_impressions FROM cur c, prev p
  `;

  const dailyQuery = `
    SELECT
      data_date           AS date,
      SUM(clicks)         AS clicks,
      SUM(impressions)    AS impressions
    FROM ${GSC_TABLE}
    WHERE data_date BETWEEN '${startDate}' AND '${endDate}' ${domainFilter}
    GROUP BY 1 ORDER BY 1
  `;

  const keywordsQuery = `
    SELECT
      query,
      SUM(clicks)      AS clicks,
      SUM(impressions) AS impressions,
      SAFE_DIVIDE(SUM(clicks), SUM(impressions)) AS ctr,
      SAFE_DIVIDE(SUM(position * impressions), SUM(impressions)) AS position
    FROM ${GSC_TABLE}
    WHERE data_date BETWEEN '${startDate}' AND '${endDate}'
      AND query IS NOT NULL ${domainFilter}
    GROUP BY 1 ORDER BY 2 DESC LIMIT 25
  `;

  const pagesQuery = `
    SELECT
      url,
      SUM(clicks)      AS clicks,
      SUM(impressions) AS impressions,
      SAFE_DIVIDE(SUM(clicks), SUM(impressions)) AS ctr,
      SAFE_DIVIDE(SUM(position * impressions), SUM(impressions)) AS position
    FROM ${GSC_TABLE}
    WHERE data_date BETWEEN '${startDate}' AND '${endDate}' ${domainFilter}
    GROUP BY 1 ORDER BY 2 DESC LIMIT 20
  `;

  const deviceQuery = `
    SELECT
      device,
      SUM(clicks) AS clicks
    FROM ${GSC_TABLE}
    WHERE data_date BETWEEN '${startDate}' AND '${endDate}' ${domainFilter}
    GROUP BY 1 ORDER BY 2 DESC
  `;

  const posBucketQuery = `
    SELECT
      CASE
        WHEN position <= 3  THEN '1–3'
        WHEN position <= 10 THEN '4–10'
        WHEN position <= 20 THEN '11–20'
        WHEN position <= 50 THEN '21–50'
        ELSE '51+'
      END AS label,
      SUM(clicks) AS count
    FROM ${GSC_TABLE}
    WHERE data_date BETWEEN '${startDate}' AND '${endDate}' ${domainFilter}
    GROUP BY 1
    ORDER BY MIN(position)
  `;

  try {
    const [statsR, dailyR, kwR, pagesR, deviceR, posR] = await Promise.allSettled([
      bqUS.query({ query: statsQuery,   useLegacySql: false }),
      bqUS.query({ query: dailyQuery,   useLegacySql: false }),
      bqUS.query({ query: keywordsQuery,useLegacySql: false }),
      bqUS.query({ query: pagesQuery,   useLegacySql: false }),
      bqUS.query({ query: deviceQuery,  useLegacySql: false }),
      bqUS.query({ query: posBucketQuery,useLegacySql:false }),
    ]);

    const ok = r => r.status === 'fulfilled' ? r.value[0] : [];
    const statsRow = ok(statsR)[0] || {};

    return res.status(200).json({
      stats: {
        clicks:           parseInt(statsRow.clicks           || 0),
        impressions:      parseInt(statsRow.impressions      || 0),
        ctr:              parseFloat(statsRow.ctr            || 0),
        avg_position:     parseFloat(statsRow.avg_position   || 0),
        prev_clicks:      parseInt(statsRow.prev_clicks      || 0),
        prev_impressions: parseInt(statsRow.prev_impressions || 0),
      },
      daily: ok(dailyR).map(r=>({
        date:        r.date?.value || String(r.date),
        clicks:      parseInt(r.clicks      || 0),
        impressions: parseInt(r.impressions || 0),
      })),
      keywords: ok(kwR).map(r=>({
        query:       r.query,
        clicks:      parseInt(r.clicks      || 0),
        impressions: parseInt(r.impressions || 0),
        ctr:         parseFloat(r.ctr       || 0),
        position:    parseFloat(r.position  || 0),
      })),
      pages: ok(pagesR).map(r=>({
        url:         r.url,
        clicks:      parseInt(r.clicks      || 0),
        impressions: parseInt(r.impressions || 0),
        ctr:         parseFloat(r.ctr       || 0),
        position:    parseFloat(r.position  || 0),
      })),
      devices:     ok(deviceR).map(r=>({ device:r.device, clicks:parseInt(r.clicks||0) })),
      pos_buckets: ok(posR).map(r=>({ label:r.label, count:parseInt(r.count||0) })),
    });
  } catch (err) {
    console.error('[analytics/gsc] error:', err.message);
    return res.status(500).json({ error: err.message });
  }
}

/* ═══════════════════════════════════════════════════════
   MATOMO
   Source: matomo_export dataset (europe-west3)
   ⚠️  Table names depend on your Matomo → BQ export setup.
       Common tables: matomo_visits, matomo_actions, matomo_log_visit
       Adjust table names below after confirming with:
       SELECT table_name FROM `for-ga4-bitquery-new.matomo_export.INFORMATION_SCHEMA.TABLES`
═══════════════════════════════════════════════════════ */
async function handleMatomo(req, res, days) {
  const proj      = `for-ga4-bitquery-new.${MATOMO_DATASET}`;
  const endDate   = fmtDate(new Date());
  const startDate = fmtDate(daysAgo(days));

  // ⚠️  Adjust table names to match your Matomo BQ export
  const VISITS_TABLE = `\`${proj}.matomo_log_visit\``;

  const statsQuery = `
    SELECT
      COUNT(*)                                AS visits,
      COUNT(DISTINCT idvisitor)               AS unique_visitors,
      SUM(visit_total_actions)                AS actions,
      AVG(visit_total_time)                   AS avg_duration_sec,
      SAFE_DIVIDE(
        COUNTIF(visit_total_actions = 1),
        COUNT(*)
      )                                        AS bounce_rate
    FROM ${VISITS_TABLE}
    WHERE DATE(visit_first_action_time) BETWEEN '${startDate}' AND '${endDate}'
  `;

  const dailyQuery = `
    SELECT
      DATE(visit_first_action_time)  AS date,
      COUNT(*)                       AS visits,
      SUM(visit_total_actions)       AS actions
    FROM ${VISITS_TABLE}
    WHERE DATE(visit_first_action_time) BETWEEN '${startDate}' AND '${endDate}'
    GROUP BY 1 ORDER BY 1
  `;

  const channelQuery = `
    SELECT
      COALESCE(referer_type, 'direct') AS channel,
      COUNT(*)                          AS visits
    FROM ${VISITS_TABLE}
    WHERE DATE(visit_first_action_time) BETWEEN '${startDate}' AND '${endDate}'
    GROUP BY 1 ORDER BY 2 DESC LIMIT 8
  `;

  const referrersQuery = `
    SELECT
      REGEXP_EXTRACT(referer_url, r'https?://([^/]+)') AS referrer,
      COUNT(*)                                          AS visits,
      SUM(visit_total_actions)                          AS actions
    FROM ${VISITS_TABLE}
    WHERE DATE(visit_first_action_time) BETWEEN '${startDate}' AND '${endDate}'
      AND referer_url IS NOT NULL AND referer_url != ''
    GROUP BY 1 HAVING referrer IS NOT NULL
    ORDER BY 2 DESC LIMIT 10
  `;

  try {
    const [statsR, dailyR, channelR, referrersR] = await Promise.allSettled([
      bqEU.query({ query: statsQuery,    useLegacySql: false }),
      bqEU.query({ query: dailyQuery,    useLegacySql: false }),
      bqEU.query({ query: channelQuery,  useLegacySql: false }),
      bqEU.query({ query: referrersQuery,useLegacySql: false }),
    ]);

    const ok = r => r.status === 'fulfilled' ? r.value[0] : [];
    const statsRow = ok(statsR)[0] || {};

    return res.status(200).json({
      stats: {
        visits:            parseInt(statsRow.visits            || 0),
        unique_visitors:   parseInt(statsRow.unique_visitors   || 0),
        actions:           parseInt(statsRow.actions           || 0),
        avg_duration_sec:  Math.round(parseFloat(statsRow.avg_duration_sec || 0)),
        bounce_rate:       parseFloat(statsRow.bounce_rate     || 0),
      },
      daily: ok(dailyR).map(r=>({
        date:    r.date?.value || String(r.date),
        visits:  parseInt(r.visits  || 0),
        actions: parseInt(r.actions || 0),
      })),
      channels:  ok(channelR).map(r=>({ channel:r.channel, visits:parseInt(r.visits||0) })),
      referrers: ok(referrersR).map(r=>({ referrer:r.referrer, visits:parseInt(r.visits||0), actions:parseInt(r.actions||0) })),
    });
  } catch (err) {
    console.error('[analytics/matomo] error:', err.message);
    return res.status(500).json({ error: err.message });
  }
}

/* ═══════════════════════════════════════════════════════
   UTILS
═══════════════════════════════════════════════════════ */
function fmtDate(d){ return d.toISOString().substring(0,10); }
function daysAgo(n){ const d=new Date(); d.setDate(d.getDate()-n); return d; }
function stripOrigin(url){
  if(!url) return '/';
  try{ return new URL(url).pathname || '/'; } catch(e){ return url; }
}
