// api/professional-analytics.js
// GET /api/professional-analytics?username=vitalik&days=28
//
// Returns GA4 + GSC data for a specific professional's profile page:
//   app.coinpedia.org/{username}/
//
// ─────────────────────────────────────────────────────────
// ⚠️  CONFIGURE THESE AFTER RUNNING bq-discover:
//     Replace the table name placeholders with real table names.
//     Run /bq-discover.html → copy the detected table paths.
// ─────────────────────────────────────────────────────────

const { BigQuery } = require('@google-cloud/bigquery');

const ALLOWED_TOKENS = ['coinpedia-admin-2026', 'coinpedia-team-2026'];
const PROJECT = 'for-ga4-bitquery-new';

// ── Fill these in after running bq-discover ──────────────
//
// GA4: Standard BQ export uses date-sharded tables: events_YYYYMMDD
//      Dataset is usually named after the GA4 property ID: analytics_XXXXXXXXX
//      OR your custom dataset: cp_wp_bigquery
//
// Placeholder — replace with real path from bq-discover output:
const GA4_DATASET  = process.env.GA4_DATASET  || 'cp_wp_bigquery';   // e.g. analytics_123456789
const GA4_TABLE    = process.env.GA4_TABLE     || 'events_*';         // date-sharded pattern

// GSC: Search Console BQ export — table is usually searchdata_site_impression
//      Dataset: wherever GSC is exported (check bq-discover output)
//
const GSC_DATASET  = process.env.GSC_DATASET   || 'qd_cp_app_events'; // replace after discover
const GSC_TABLE    = process.env.GSC_TABLE     || 'searchdata_site_impression'; // replace after discover

// Profile base URL — GSC property URL format
const PROFILE_BASE = 'https://app.coinpedia.org/';

// ── BQ Clients ───────────────────────────────────────────
const bqGA4 = new BigQuery({ projectId: PROJECT, location: 'us-central1' }); // GA4 dataset region
const bqGSC = new BigQuery({ projectId: PROJECT });                            // GSC dataset region (US)

module.exports = async (req, res) => {
  /* Auth */
  const token = (req.headers.authorization || '').replace('Bearer ', '').trim();
  if (!ALLOWED_TOKENS.includes(token)) return res.status(401).json({ error: 'Unauthorized' });

  const username = (req.query.username || '').trim().toLowerCase();
  if (!username) return res.status(400).json({ error: 'username required' });

  const days      = Math.min(90, Math.max(1, parseInt(req.query.days || '28')));
  const endDate   = fmtDate(new Date());
  const startDate = fmtDate(daysAgo(days));
  const prevEnd   = fmtDate(daysAgo(days + 1));
  const prevStart = fmtDate(daysAgo(days * 2));

  // The profile page URL patterns to match against
  const profilePath = `/${username}/`;
  const profileUrl  = PROFILE_BASE + username + '/';
  const profileUrlNoSlash = PROFILE_BASE + username;

  /* ═══════════════════════════════════════════════════════
     GA4 QUERIES
     Standard GA4 BQ export schema:
       event_name, user_pseudo_id, event_timestamp,
       event_params (REPEATED RECORD: key, value),
       device.category, geo.country, traffic_source.medium
  ═══════════════════════════════════════════════════════ */

  const ga4Table = `\`${PROJECT}.${GA4_DATASET}.${GA4_TABLE}\``;

  // Pageview count, unique users, avg engagement time for this profile page
  const ga4StatsQuery = `
    WITH page_events AS (
      SELECT
        user_pseudo_id,
        event_timestamp,
        (SELECT value.string_value FROM UNNEST(event_params) WHERE key = 'page_location')    AS page_url,
        (SELECT value.int_value    FROM UNNEST(event_params) WHERE key = 'engagement_time_msec') AS engage_ms
      FROM ${ga4Table}
      WHERE event_name = 'page_view'
        AND _TABLE_SUFFIX BETWEEN '${startDate.replace(/-/g,'')}' AND '${endDate.replace(/-/g,'')}'
    ),
    cur AS (
      SELECT
        COUNT(*)                        AS pageviews,
        COUNT(DISTINCT user_pseudo_id)  AS unique_users,
        AVG(engage_ms / 1000)           AS avg_engage_sec
      FROM page_events
      WHERE REGEXP_CONTAINS(page_url, r'(?i)/${escRegex(username)}[/]?(?:[?#]|$)')
    ),
    prev AS (
      SELECT COUNT(*) AS prev_pageviews, COUNT(DISTINCT user_pseudo_id) AS prev_users
      FROM (
        SELECT
          user_pseudo_id,
          (SELECT value.string_value FROM UNNEST(event_params) WHERE key = 'page_location') AS page_url
        FROM ${ga4Table}
        WHERE event_name = 'page_view'
          AND _TABLE_SUFFIX BETWEEN '${prevStart.replace(/-/g,'')}' AND '${prevEnd.replace(/-/g,'')}'
      )
      WHERE REGEXP_CONTAINS(page_url, r'(?i)/${escRegex(username)}[/]?(?:[?#]|$)')
    )
    SELECT c.*, p.prev_pageviews, p.prev_users
    FROM cur c, prev p
  `;

  // Daily pageviews for sparkline
  const ga4DailyQuery = `
    SELECT
      PARSE_DATE('%Y%m%d', _TABLE_SUFFIX) AS date,
      COUNT(*)                             AS pageviews,
      COUNT(DISTINCT user_pseudo_id)       AS users
    FROM ${ga4Table}
    WHERE event_name = 'page_view'
      AND _TABLE_SUFFIX BETWEEN '${startDate.replace(/-/g,'')}' AND '${endDate.replace(/-/g,'')}'
      AND (SELECT value.string_value FROM UNNEST(event_params) WHERE key = 'page_location')
          LIKE '%${username.replace(/'/g,"''")}%'
    GROUP BY 1 ORDER BY 1
  `;

  // Traffic sources hitting this profile page
  const ga4SourcesQuery = `
    SELECT
      COALESCE(traffic_source.medium, '(none)') AS source,
      COUNT(DISTINCT user_pseudo_id)             AS users
    FROM ${ga4Table}
    WHERE event_name = 'session_start'
      AND _TABLE_SUFFIX BETWEEN '${startDate.replace(/-/g,'')}' AND '${endDate.replace(/-/g,'')}'
      AND (
        SELECT value.string_value FROM UNNEST(event_params)
        WHERE key = 'page_location'
      ) LIKE '%${username.replace(/'/g,"''")}%'
    GROUP BY 1 ORDER BY 2 DESC LIMIT 6
  `;

  // Countries viewing this profile
  const ga4CountriesQuery = `
    SELECT
      geo.country              AS country,
      COUNT(DISTINCT user_pseudo_id) AS users
    FROM ${ga4Table}
    WHERE event_name = 'page_view'
      AND _TABLE_SUFFIX BETWEEN '${startDate.replace(/-/g,'')}' AND '${endDate.replace(/-/g,'')}'
      AND (SELECT value.string_value FROM UNNEST(event_params) WHERE key = 'page_location')
          LIKE '%${username.replace(/'/g,"''")}%'
    GROUP BY 1 HAVING country IS NOT NULL AND country != ''
    ORDER BY 2 DESC LIMIT 8
  `;

  // Device breakdown
  const ga4DevicesQuery = `
    SELECT
      device.category          AS device,
      COUNT(DISTINCT user_pseudo_id) AS users
    FROM ${ga4Table}
    WHERE event_name = 'page_view'
      AND _TABLE_SUFFIX BETWEEN '${startDate.replace(/-/g,'')}' AND '${endDate.replace(/-/g,'')}'
      AND (SELECT value.string_value FROM UNNEST(event_params) WHERE key = 'page_location')
          LIKE '%${username.replace(/'/g,"''")}%'
    GROUP BY 1 ORDER BY 2 DESC
  `;

  /* ═══════════════════════════════════════════════════════
     GSC QUERIES
     Standard GSC BQ export schema (searchdata_site_impression):
       data_date, site_url, url, query, country, device,
       clicks, impressions, ctr, position
  ═══════════════════════════════════════════════════════ */

  const gscTable = `\`${PROJECT}.${GSC_DATASET}.${GSC_TABLE}\``;

  // Overall GSC stats for this profile URL
  const gscStatsQuery = `
    WITH cur AS (
      SELECT
        SUM(clicks)      AS clicks,
        SUM(impressions) AS impressions,
        SAFE_DIVIDE(SUM(clicks), SUM(impressions)) AS ctr,
        SAFE_DIVIDE(SUM(position * impressions), SUM(impressions)) AS avg_position
      FROM ${gscTable}
      WHERE data_date BETWEEN '${startDate}' AND '${endDate}'
        AND (
          url LIKE '%/${username.replace(/'/g,"''")}/%'
          OR url LIKE '%/${username.replace(/'/g,"''")}?%'
          OR url = '${profileUrl.replace(/'/g,"''")}'
          OR url = '${profileUrlNoSlash.replace(/'/g,"''")}'
        )
    ),
    prev AS (
      SELECT SUM(clicks) AS prev_clicks, SUM(impressions) AS prev_impressions
      FROM ${gscTable}
      WHERE data_date BETWEEN '${prevStart}' AND '${prevEnd}'
        AND url LIKE '%/${username.replace(/'/g,"''")}%'
    )
    SELECT c.*, p.prev_clicks, p.prev_impressions FROM cur c, prev p
  `;

  // Daily GSC trend for this profile
  const gscDailyQuery = `
    SELECT
      data_date        AS date,
      SUM(clicks)      AS clicks,
      SUM(impressions) AS impressions
    FROM ${gscTable}
    WHERE data_date BETWEEN '${startDate}' AND '${endDate}'
      AND url LIKE '%/${username.replace(/'/g,"''")}%'
    GROUP BY 1 ORDER BY 1
  `;

  // Top queries driving traffic to this profile
  const gscQueriesQuery = `
    SELECT
      query,
      SUM(clicks)      AS clicks,
      SUM(impressions) AS impressions,
      SAFE_DIVIDE(SUM(clicks), SUM(impressions)) AS ctr,
      SAFE_DIVIDE(SUM(position * impressions), SUM(impressions)) AS avg_position
    FROM ${gscTable}
    WHERE data_date BETWEEN '${startDate}' AND '${endDate}'
      AND url LIKE '%/${username.replace(/'/g,"''")}%'
      AND query IS NOT NULL
    GROUP BY 1 ORDER BY 2 DESC LIMIT 15
  `;

  // Also: queries containing the username/name (to capture brand search even to other pages)
  const gscBrandQuery = `
    SELECT
      query,
      SUM(clicks)      AS clicks,
      SUM(impressions) AS impressions,
      SAFE_DIVIDE(SUM(clicks), SUM(impressions)) AS ctr,
      SAFE_DIVIDE(SUM(position * impressions), SUM(impressions)) AS avg_position
    FROM ${gscTable}
    WHERE data_date BETWEEN '${startDate}' AND '${endDate}'
      AND LOWER(query) LIKE '%${username.replace(/'/g,"''")}%'
    GROUP BY 1 ORDER BY 3 DESC LIMIT 10
  `;

  /* ── Run all in parallel ─────────────────────────────── */
  const [
    ga4StatsR, ga4DailyR, ga4SrcR, ga4CtrR, ga4DevR,
    gscStatsR, gscDailyR, gscQwR, gscBrandR,
  ] = await Promise.allSettled([
    bqGA4.query({ query: ga4StatsQuery,    useLegacySql: false }),
    bqGA4.query({ query: ga4DailyQuery,    useLegacySql: false }),
    bqGA4.query({ query: ga4SourcesQuery,  useLegacySql: false }),
    bqGA4.query({ query: ga4CountriesQuery,useLegacySql: false }),
    bqGA4.query({ query: ga4DevicesQuery,  useLegacySql: false }),
    bqGSC.query({ query: gscStatsQuery,    useLegacySql: false }),
    bqGSC.query({ query: gscDailyQuery,    useLegacySql: false }),
    bqGSC.query({ query: gscQueriesQuery,  useLegacySql: false }),
    bqGSC.query({ query: gscBrandQuery,    useLegacySql: false }),
  ]);

  const ok = r => r.status === 'fulfilled' ? r.value[0] : [];
  const ga4Stats = ok(ga4StatsR)[0] || {};
  const gscStats = ok(gscStatsR)[0] || {};

  return res.status(200).json({
    username,
    profile_url: profileUrl,
    period: { days, start: startDate, end: endDate },

    ga4: {
      stats: {
        pageviews:       parseInt(ga4Stats.pageviews      || 0),
        unique_users:    parseInt(ga4Stats.unique_users   || 0),
        avg_engage_sec:  Math.round(parseFloat(ga4Stats.avg_engage_sec || 0)),
        prev_pageviews:  parseInt(ga4Stats.prev_pageviews || 0),
        prev_users:      parseInt(ga4Stats.prev_users     || 0),
      },
      daily: ok(ga4DailyR).map(r=>({
        date:      r.date?.value || String(r.date),
        pageviews: parseInt(r.pageviews || 0),
        users:     parseInt(r.users     || 0),
      })),
      sources:   ok(ga4SrcR).map(r=>({ source:r.source,  users:parseInt(r.users||0) })),
      countries: ok(ga4CtrR).map(r=>({ country:r.country,users:parseInt(r.users||0) })),
      devices:   ok(ga4DevR).map(r=>({ device:r.device,  users:parseInt(r.users||0) })),
    },

    gsc: {
      stats: {
        clicks:           parseInt(gscStats.clicks           || 0),
        impressions:      parseInt(gscStats.impressions      || 0),
        ctr:              parseFloat(gscStats.ctr            || 0),
        avg_position:     parseFloat(gscStats.avg_position   || 0),
        prev_clicks:      parseInt(gscStats.prev_clicks      || 0),
        prev_impressions: parseInt(gscStats.prev_impressions || 0),
      },
      daily: ok(gscDailyR).map(r=>({
        date:        r.date?.value || String(r.date),
        clicks:      parseInt(r.clicks      || 0),
        impressions: parseInt(r.impressions || 0),
      })),
      queries: ok(gscQwR).map(r=>({
        query:        r.query,
        clicks:       parseInt(r.clicks      || 0),
        impressions:  parseInt(r.impressions || 0),
        ctr:          parseFloat(r.ctr       || 0),
        avg_position: parseFloat(r.avg_position || 0),
      })),
      brand_queries: ok(gscBrandR).map(r=>({
        query:        r.query,
        clicks:       parseInt(r.clicks      || 0),
        impressions:  parseInt(r.impressions || 0),
        ctr:          parseFloat(r.ctr       || 0),
        avg_position: parseFloat(r.avg_position || 0),
      })),
    },
  });
};

/* ── Helpers ─────────────────────────────────────────── */
function fmtDate(d){ return d.toISOString().substring(0, 10); }
function daysAgo(n){ const d = new Date(); d.setDate(d.getDate() - n); return d; }
function escRegex(s){ return s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&'); }
