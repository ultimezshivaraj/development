// api/agent-professional-detail.js
// GET /api/agent-professional-detail?professional_id=3876
// Auth: Bearer coinpedia-admin-2026 | coinpedia-team-2026
//
// ══════════════════════════════════════════════════════════════
//  ALL FIELDS CONFIRMED FROM REAL BIGQUERY DATA
//  Source: Vitalik Buterin (id=3876), profile_images, social_links
//
//  KEY DISCOVERIES (vs previous assumed code):
//  ┌─────────────────────────────────┬──────────────────────────────────────┐
//  │ What code assumed               │ Real confirmed structure             │
//  ├─────────────────────────────────┼──────────────────────────────────────┤
//  │ $.username                      │ $.user_name                          │
//  │ $.email                         │ $.email_id                           │
//  │ $.phone_number                  │ $.mobile_number                      │
//  │ $.short_bio (from seo table)    │ $.user_bio on main table (HTML)      │
//  │ $.created_on.$date              │ $.created_date_n_time.$date          │
//  │ $.public_view (doesn't exist)   │ $.account_visible_type (2=public)    │
//  │ _id = MongoDB string            │ _id = INTEGER (e.g. 3876)            │
//  │ country via JOIN                │ $.country_name on main table         │
//  │ profile_images FK = user_id     │ FK = user_row_id                     │
//  │ image type 3 = real photo       │ type 3 = placeholder, 0 = real photo │
//  │ social_links: 1 row/platform    │ ONE row/user, each platform=own col  │
//  │ social_links FK = user_id       │ FK = user_row_id                     │
//  │ social values = full URLs       │ Values = partial paths/handles only  │
//  └─────────────────────────────────┴──────────────────────────────────────┘
//
//  social_links columns (confirmed): twitter, linkedin, telegram, facebook,
//    instagram, youtube_channel, website, reddit, medium, video_link,
//    other_social_links, feed_url
//
//  account_visible_type: 2=Public (74,862 users) | 1=Private (383 users)
//  profile_image_type:   0=real uploaded | 3=placeholder (skip)
// ══════════════════════════════════════════════════════════════

const { BigQuery } = require('@google-cloud/bigquery');

const ALLOWED_TOKENS = ['coinpedia-admin-2026', 'coinpedia-team-2026'];
const PROJECT  = 'for-ga4-bitquery-new';
const DATASET  = 'qd_cp_app_events';
const IMG_BASE = 'https://image.coinpedia.org/app_uploads/profile/';

// CONFIRMED: social values are already full URLs (e.g. https://twitter.com/vitalikbuterin)
// user_row_id in social_links = _id in professionals (confirmed: Vitalik both = 3876)
// other_social_links is a JSON ARRAY — handled with JSON_QUERY + JSON.parse

const bq  = new BigQuery({ projectId: PROJECT });
const tbl = t => `\`${PROJECT}.${DATASET}.${t}\``;

// Return full URL or null — values already full URLs, just sanitise empties
function cleanUrl(v) {
  if (!v || !v.trim()) return null;
  const s = v.trim();
  return s.startsWith('http') ? s : 'https://' + s;
}

// Strip HTML tags from user_bio
function stripHtml(html) {
  if (!html) return null;
  return html
    .replace(/<[^>]*>/g, ' ')
    .replace(/&nbsp;/g,  ' ').replace(/&amp;/g, '&')
    .replace(/&lt;/g,    '<').replace(/&gt;/g,  '>')
    .replace(/&rsquo;/g, "'").replace(/&ldquo;/g, '"').replace(/&rdquo;/g, '"')
    .replace(/&ndash;/g, '–').replace(/&mdash;/g, '—')
    .replace(/\s+/g, ' ').trim().substring(0, 2000) || null;
}

module.exports = async (req, res) => {
  const token = (req.headers.authorization || '').replace('Bearer ', '').trim();
  if (!ALLOWED_TOKENS.includes(token)) return res.status(401).json({ error: 'Unauthorized' });

  const pid    = (req.query.professional_id || '').trim();
  if (!pid)    return res.status(400).json({ error: 'professional_id required' });
  const pidInt = parseInt(pid);
  if (isNaN(pidInt)) return res.status(400).json({ error: 'professional_id must be a number' });

  /* ══════════════════════════════════════════════════════
     STEP 1 — Core profile (blocking)
     Table: main_db_cln_professionals
     _id is INTEGER — compare with CAST AS INT64
  ══════════════════════════════════════════════════════ */
  const coreQuery = `
    SELECT
      CAST(JSON_VALUE(data,'$._id') AS STRING)                           AS id,
      JSON_VALUE(data,'$.full_name')                                     AS full_name,
      JSON_VALUE(data,'$.user_name')                                     AS username,
      JSON_VALUE(data,'$.email_id')                                      AS email,
      JSON_VALUE(data,'$.mobile_number')                                 AS phone,
      JSON_VALUE(data,'$.about_in_one_line')                             AS about_in_one_line,
      JSON_VALUE(data,'$.user_bio')                                      AS user_bio,
      JSON_VALUE(data,'$.wallet_address')                                AS wallet_address,
      JSON_VALUE(data,'$.gender')                                        AS gender_raw,
      COALESCE(CAST(JSON_VALUE(data,'$.profile_score')             AS INT64),0) AS profile_score,
      COALESCE(CAST(JSON_VALUE(data,'$.professional_profile_score') AS INT64),0) AS score_profile,
      COALESCE(CAST(JSON_VALUE(data,'$.professional_detail_score')  AS INT64),0) AS score_detail,
      COALESCE(CAST(JSON_VALUE(data,'$.seo_details_score')          AS INT64),0) AS score_seo,
      COALESCE(CAST(JSON_VALUE(data,'$.social_media_score')         AS INT64),0) AS score_social,
      COALESCE(CAST(JSON_VALUE(data,'$.award_score')                AS INT64),0) AS score_award,
      COALESCE(CAST(JSON_VALUE(data,'$.faq_score')                  AS INT64),0) AS score_faq,
      COALESCE(CAST(JSON_VALUE(data,'$.community_score')            AS INT64),0) AS score_community,
      COALESCE(CAST(JSON_VALUE(data,'$.academy_score')              AS INT64),0) AS score_academy,
      COALESCE(CAST(JSON_VALUE(data,'$.investment_score')           AS INT64),0) AS score_investment,
      JSON_VALUE(data,'$.login_status')                                  AS login_status_raw,
      JSON_VALUE(data,'$.account_visible_type')                          AS account_visible_type,
      JSON_VALUE(data,'$.approval_status')                               AS approval_status_raw,
      JSON_VALUE(data,'$.claim_status')                                  AS claim_status_raw,
      CAST(JSON_VALUE(data,'$.view_counts') AS INT64)                    AS view_counts,
      JSON_VALUE(data,'$.location')                                      AS location,
      JSON_VALUE(data,'$.state')                                         AS state,
      JSON_VALUE(data,'$.country_name')                                  AS country_name,
      JSON_VALUE(data,'$.location_country')                              AS country_code,
      JSON_VALUE(data,'$.country_id')                                    AS country_id,
      JSON_VALUE(data,'$.latitude')                                      AS latitude,
      JSON_VALUE(data,'$.longitude')                                     AS longitude,
      SAFE_CAST(REGEXP_EXTRACT(JSON_QUERY(data,'$.created_date_n_time'),
        r'"?\\$date"?\\s*:\\s*(\\d+)') AS INT64)                        AS created_ms,
      SAFE_CAST(REGEXP_EXTRACT(JSON_QUERY(data,'$.updated_date_n_time'),
        r'"?\\$date"?\\s*:\\s*(\\d+)') AS INT64)                        AS updated_ms
    FROM ${tbl('main_db_cln_professionals')}
    WHERE CAST(JSON_VALUE(data,'$._id') AS INT64) = ${pidInt}
    LIMIT 1
  `;

  let core;
  try {
    const [rows] = await bq.query({ query: coreQuery, useLegacySql: false });
    if (!rows || !rows.length) return res.status(404).json({ error: 'Professional not found' });
    core = rows[0];
  } catch (err) {
    console.error('[professional-detail] core query failed:', err.message);
    return res.status(500).json({ error: err.message });
  }

  /* ══════════════════════════════════════════════════════
     PARALLEL QUERIES — run after core succeeds
  ══════════════════════════════════════════════════════ */
  const [imgQ, socialQ, workQ, enrichQ] = await Promise.allSettled([

    /* P1 — Profile image
       FK:   user_row_id → professionals._id (both integers)
       Skip: profile_image_type = 3 (default placeholder like men3.png)
       Use:  profile_image_type = 0 (real uploaded photo)
    */
    bq.query({ useLegacySql: false, query: `
      SELECT
        JSON_VALUE(data,'$.profile_image')      AS profile_image,
        JSON_VALUE(data,'$.profile_image_type') AS image_type
      FROM ${tbl('main_db_cln_professionals_profile_images')}
      WHERE CAST(JSON_VALUE(data,'$.user_row_id') AS INT64) = ${pidInt}
        AND JSON_VALUE(data,'$.profile_image_type') != '3'
      ORDER BY CAST(JSON_VALUE(data,'$._id') AS INT64) DESC
      LIMIT 1
    `}),

    /* P2 — Social links
       Structure: ONE row per user, each platform = its own column
       FK: user_row_id → professionals._id
       Confirmed columns:
         twitter, linkedin, telegram, facebook, instagram,
         youtube_channel, website, reddit, medium,
         video_link, other_social_links, feed_url
       Values are PARTIAL (handles/paths, not full URLs)
         Values are CONFIRMED full URLs — use cleanUrl() directly
    */
    bq.query({ useLegacySql: false, query: `
      SELECT
        JSON_VALUE(data,'$.twitter')          AS twitter,
        JSON_VALUE(data,'$.linkedin')         AS linkedin,
        JSON_VALUE(data,'$.telegram')         AS telegram,
        JSON_VALUE(data,'$.facebook')         AS facebook,
        JSON_VALUE(data,'$.instagram')        AS instagram,
        JSON_VALUE(data,'$.youtube_channel')  AS youtube_channel,
        JSON_VALUE(data,'$.website')          AS website,
        JSON_VALUE(data,'$.reddit')           AS reddit,
        JSON_VALUE(data,'$.medium')           AS medium,
        JSON_VALUE(data,'$.video_link')       AS video_link,
        JSON_QUERY(data,'$.other_social_links')  AS other_social_links_raw,
        JSON_VALUE(data,'$.feed_url')         AS feed_url
      FROM ${tbl('main_db_cln_professionals_social_links')}
      WHERE CAST(JSON_VALUE(data,'$.user_row_id') AS INT64) = ${pidInt}
      LIMIT 1
    `}),

    /* P3 — Work experiences
       FK: user_id → professionals._id (integer cast required)
    */
    bq.query({ useLegacySql: false, query: `
      SELECT
        JSON_VALUE(data,'$.job_title')         AS role_title,
        JSON_VALUE(data,'$.company_name')      AS company_name,
        JSON_VALUE(data,'$.start_date')        AS start_date,
        JSON_VALUE(data,'$.end_date')          AS end_date,
        JSON_VALUE(data,'$.currently_working') AS currently_working,
        JSON_VALUE(data,'$.company_logo')      AS company_logo,
        JSON_VALUE(data,'$.location')          AS location,
        JSON_VALUE(data,'$.description')       AS description
      FROM ${tbl('main_db_cln_professionals_work_experiences')}
      WHERE CAST(JSON_VALUE(data,'$.user_id') AS INT64) = ${pidInt}
      ORDER BY
        CASE WHEN JSON_VALUE(data,'$.currently_working') = 'true' THEN 0 ELSE 1 END,
        JSON_VALUE(data,'$.start_date') DESC
    `}),

    /* P4 — Enrichment (table may not exist yet — gracefully handled) */
    bq.query({ useLegacySql: false, query: `
      SELECT
        section, field_name, current_value, agent_value, final_value,
        source_url, source_name, confidence, status,
        reviewed_by, review_notes,
        FORMAT_TIMESTAMP('%Y-%m-%d', reviewed_at) AS reviewed_at,
        FORMAT_TIMESTAMP('%Y-%m-%d', created_at)  AS created_at,
        run_id, agent_version
      FROM ${tbl('Professionals_Analyst_AGENT')}
      WHERE professional_id = '${pidInt}'
      ORDER BY created_at DESC
    `}),
  ]);

  const resolve = r => r.status === 'fulfilled' ? r.value[0] : [];

  const imgRows    = resolve(imgQ);
  const socialRows = resolve(socialQ);
  const workRows   = resolve(workQ);
  const enrichRows = resolve(enrichQ);

  /* ── Profile image ─────────────────────────────────────── */
  const imgFilename   = imgRows[0]?.profile_image?.trim() || null;
  const profileImgUrl = imgFilename ? IMG_BASE + imgFilename : null;

  /* ── Social links — build full URLs ────────────────────── */
  const s = socialRows[0] || {};
  const socialLinks = {
    // All values are confirmed full URLs — use cleanUrl() directly
    twitter_url:        cleanUrl(s.twitter),
    linkedin_url:       cleanUrl(s.linkedin),
    telegram_url:       cleanUrl(s.telegram),
    facebook_url:       cleanUrl(s.facebook),
    instagram_url:      cleanUrl(s.instagram),
    youtube_url:        cleanUrl(s.youtube_channel),
    website_url:        cleanUrl(s.website),
    reddit_url:         cleanUrl(s.reddit),
    medium_url:         cleanUrl(s.medium),
    video_link_url:     cleanUrl(s.video_link),
    // other_social_links is a JSON ARRAY — parse it
    other_social_links: (() => { try { const a = JSON.parse(s.other_social_links_raw || '[]'); return Array.isArray(a) ? a.filter(Boolean) : []; } catch { return []; } })(),
    feed_url:           cleanUrl(s.feed_url),
  };

  /* ── Current role from work experiences ────────────────── */
  const currentJob     = workRows.find(r => r.currently_working === 'true') || null;
  const currentRole    = currentJob?.role_title?.trim()   || null;
  const currentCompany = currentJob?.company_name?.trim() || null;

  /* ── Decode fields ─────────────────────────────────────── */
  const visType  = parseInt(core.account_visible_type || '0');
  const isPublic = visType === 2; // 2=Public (74,862) | 1=Private (383)

  /* ── Build response ────────────────────────────────────── */
  const professional = {
    _id:               core.id,
    full_name:         core.full_name?.trim()         || null,
    username:          core.username?.trim()          || null,
    email:             core.email?.trim()             || null,
    phone:             core.phone?.trim()             || null,
    about_in_one_line: core.about_in_one_line?.trim() || null,
    wallet_address:    core.wallet_address?.trim()    || null,
    gender:            parseInt(core.gender_raw)      || null,

    // Bio — HTML stripped for plain text display; raw HTML also available
    bio:               stripHtml(core.user_bio),
    bio_html:          core.user_bio || null,

    // Current role (from work_experiences, currently_working=true)
    current_role:      currentRole,
    current_company:   currentCompany,

    // Scores
    profile_score:  parseInt(core.profile_score) || 0,
    score_breakdown: {
      profile:    parseInt(core.score_profile)    || 0,
      detail:     parseInt(core.score_detail)     || 0,
      seo:        parseInt(core.score_seo)        || 0,
      social:     parseInt(core.score_social)     || 0,
      award:      parseInt(core.score_award)      || 0,
      faq:        parseInt(core.score_faq)        || 0,
      community:  parseInt(core.score_community)  || 0,
      academy:    parseInt(core.score_academy)    || 0,
      investment: parseInt(core.score_investment) || 0,
    },

    // Status
    login_status:         parseInt(core.login_status_raw) === 1 ? 1 : 0,
    is_active:            parseInt(core.login_status_raw) === 1,
    public_view:          isPublic,
    account_visible_type: visType,
    approval_status:      parseInt(core.approval_status_raw) || 0,
    claim_status:         parseInt(core.claim_status_raw)    || 0,
    view_counts:          parseInt(core.view_counts)         || 0,

    // Location — stored directly on main table, no JOIN needed
    location:      core.location?.trim()     || null,
    state:         core.state?.trim()        || null,
    country_name:  core.country_name?.trim() || null,
    country_code:  core.country_code?.trim() || null,
    country_id:    parseInt(core.country_id) || null,
    latitude:      core.latitude  ? parseFloat(core.latitude)  : null,
    longitude:     core.longitude ? parseFloat(core.longitude) : null,

    // Image (FK=user_row_id, type=0 only)
    profile_image:     imgFilename,
    profile_image_url: profileImgUrl,

    // Dates
    created_on: core.created_ms
      ? new Date(parseInt(core.created_ms)).toISOString().substring(0, 10)
      : null,
    updated_on: core.updated_ms
      ? new Date(parseInt(core.updated_ms)).toISOString().substring(0, 10)
      : null,

    // Profile URL (constructed from username)
    profile_url: core.username?.trim()
      ? `https://app.coinpedia.org/${core.username.trim()}/`
      : null,

    // Social links (all built from flat columns, full URLs)
    ...socialLinks,
  };

  // Work experiences array
  const work_experiences = workRows.map(r => ({
    role_title:       r.role_title?.trim()   || null,
    company_name:     r.company_name?.trim() || null,
    start_date:       r.start_date?.trim()   || null,
    end_date:         r.end_date?.trim()     || null,
    is_current:       r.currently_working === 'true',
    company_logo:     r.company_logo?.trim() || null,
    company_logo_url: r.company_logo?.trim() ? IMG_BASE + r.company_logo.trim() : null,
    location:         r.location?.trim()     || null,
    description:      r.description?.trim()  || null,
  }));

  // Enrichment rows
  const enrichment = enrichRows.map(r => ({
    section:       r.section,
    field_name:    r.field_name,
    current_value: r.current_value || '',
    agent_value:   r.agent_value   || '',
    final_value:   r.final_value   || '',
    source_url:    r.source_url    || null,
    source_name:   r.source_name   || null,
    confidence:    r.confidence    || null,
    status:        r.status,
    reviewed_by:   r.reviewed_by   || null,
    review_notes:  r.review_notes  || null,
    reviewed_at:   r.reviewed_at   || null,
    created_at:    r.created_at    || null,
    run_id:        r.run_id        || null,
    agent_version: r.agent_version || null,
  }));

  return res.status(200).json({ professional, work_experiences, enrichment });
};
