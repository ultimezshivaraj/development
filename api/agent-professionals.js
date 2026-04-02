// api/agent-professionals.js
// GET /api/agent-professionals?page=1&limit=20&search=&status=&sort=score_desc
//
// ══════════════════════════════════════════════════════════════
//  ALL PATHS CONFIRMED FROM REAL BIGQUERY DATA
//
//  social_links:  ONE row/user · each platform = its own column
//                 FK = user_row_id (integer)
//                 Columns: twitter, linkedin, telegram, facebook,
//                 instagram, youtube_channel, website, reddit,
//                 medium, video_link, other_social_links, feed_url
//
//  profile_images: FK = user_row_id · type 0=real · type 3=skip
//  account_visible_type: 2=Public | 1=Private
//  _id: INTEGER (not string)
// ══════════════════════════════════════════════════════════════

const { BigQuery } = require('@google-cloud/bigquery');

const ALLOWED_TOKENS = ['coinpedia-admin-2026', 'coinpedia-team-2026'];
const PROJECT = 'for-ga4-bitquery-new';
const DATASET = 'qd_cp_app_events';
const bq  = new BigQuery({ projectId: PROJECT });
const tbl = t => `\`${PROJECT}.${DATASET}.${t}\``;

module.exports = async (req, res) => {
  const token = (req.headers.authorization || '').replace('Bearer ', '').trim();
  if (!ALLOWED_TOKENS.includes(token)) return res.status(401).json({ error: 'Unauthorized' });

  const page       = Math.max(1, parseInt(req.query.page   || '1'));
  const limit      = Math.min(100, Math.max(1, parseInt(req.query.limit || '20')));
  const offset     = (page - 1) * limit;
  const search     = (req.query.search     || '').trim();
  const status     = (req.query.status     || '').trim();
  const visibility = (req.query.visibility || '').trim();
  const enrichment = (req.query.enrichment || '').trim();
  const scoreMin   = parseInt(req.query.score_min || '0');
  const scoreMax   = parseInt(req.query.score_max || '100');
  const sort       = (req.query.sort || 'score_desc').trim();

  /* ── WHERE clauses ─────────────────────────────────────── */
  const where = [];
  if (search) {
    const s = search.replace(/'/g, "''");
    where.push(`(
      LOWER(JSON_VALUE(data,'$.full_name'))     LIKE LOWER('%${s}%')
      OR LOWER(JSON_VALUE(data,'$.user_name'))  LIKE LOWER('%${s}%')
      OR LOWER(JSON_VALUE(data,'$.email_id'))   LIKE LOWER('%${s}%')
      OR LOWER(JSON_VALUE(data,'$.location'))   LIKE LOWER('%${s}%')
    )`);
  }
  if (status === 'active')   where.push(`JSON_VALUE(data,'$.login_status') = '1'`);
  if (status === 'inactive') where.push(`JSON_VALUE(data,'$.login_status') != '1'`);
  if (visibility === 'public')  where.push(`JSON_VALUE(data,'$.account_visible_type') = '2'`);
  if (visibility === 'private') where.push(`JSON_VALUE(data,'$.account_visible_type') = '1'`);
  if (scoreMin > 0)   where.push(`COALESCE(CAST(JSON_VALUE(data,'$.profile_score') AS INT64),0) >= ${scoreMin}`);
  if (scoreMax < 100) where.push(`COALESCE(CAST(JSON_VALUE(data,'$.profile_score') AS INT64),0) <= ${scoreMax}`);
  const whereClause = where.length ? 'WHERE ' + where.join(' AND ') : '';

  /* ── Sort ─────────────────────────────────────────────── */
  const orderMap = {
    score_desc:   `COALESCE(CAST(JSON_VALUE(data,'$.profile_score') AS INT64),0) DESC`,
    score_asc:    `COALESCE(CAST(JSON_VALUE(data,'$.profile_score') AS INT64),0) ASC`,
    name_asc:     `JSON_VALUE(data,'$.full_name') ASC`,
    views_desc:   `COALESCE(CAST(JSON_VALUE(data,'$.view_counts')   AS INT64),0) DESC`,
    created_desc: `SAFE_CAST(REGEXP_EXTRACT(JSON_QUERY(data,'$.created_date_n_time'),r'"?\\$date"?\\s*:\\s*(\\d+)') AS INT64) DESC`,
    created_asc:  `SAFE_CAST(REGEXP_EXTRACT(JSON_QUERY(data,'$.created_date_n_time'),r'"?\\$date"?\\s*:\\s*(\\d+)') AS INT64) ASC`,
  };
  const orderBy = orderMap[sort] || orderMap.score_desc;

  /* ── Enrichment join ──────────────────────────────────── */
  let enrichJoin = '', enrichWhere = '';
  if (enrichment === 'pending') {
    enrichJoin  = `LEFT JOIN (SELECT professional_id, COUNT(*) AS cnt FROM ${tbl('Professionals_Analyst_AGENT')} WHERE status='pending' GROUP BY 1) ea ON ea.professional_id = CAST(JSON_VALUE(p.data,'$._id') AS STRING)`;
    enrichWhere = `AND ea.cnt > 0`;
  } else if (enrichment === 'approved') {
    enrichJoin  = `LEFT JOIN (SELECT professional_id, COUNT(*) AS cnt FROM ${tbl('Professionals_Analyst_AGENT')} WHERE status='approved' GROUP BY 1) ea ON ea.professional_id = CAST(JSON_VALUE(p.data,'$._id') AS STRING)`;
    enrichWhere = `AND ea.cnt > 0`;
  } else if (enrichment === 'none') {
    enrichJoin  = `LEFT JOIN (SELECT professional_id FROM ${tbl('Professionals_Analyst_AGENT')} GROUP BY 1) ea ON ea.professional_id = CAST(JSON_VALUE(p.data,'$._id') AS STRING)`;
    enrichWhere = `AND ea.professional_id IS NULL`;
  }

  /* ── Main data query ──────────────────────────────────── */
  const dataQuery = `
    SELECT
      CAST(JSON_VALUE(p.data,'$._id') AS STRING)                AS id,
      JSON_VALUE(p.data,'$.full_name')                          AS full_name,
      JSON_VALUE(p.data,'$.user_name')                          AS username,
      JSON_VALUE(p.data,'$.email_id')                           AS email,
      JSON_VALUE(p.data,'$.about_in_one_line')                  AS about_in_one_line,
      JSON_VALUE(p.data,'$.location')                           AS location,
      JSON_VALUE(p.data,'$.location_country')                   AS country_code,
      JSON_VALUE(p.data,'$.state')                              AS state,
      COALESCE(CAST(JSON_VALUE(p.data,'$.profile_score') AS INT64),0) AS profile_score,
      JSON_VALUE(p.data,'$.login_status')                       AS login_status_raw,
      JSON_VALUE(p.data,'$.account_visible_type')               AS account_visible_type,
      JSON_VALUE(p.data,'$.approval_status')                    AS approval_status,
      JSON_VALUE(p.data,'$.claim_status')                       AS claim_status,
      CAST(JSON_VALUE(p.data,'$.view_counts') AS INT64)         AS view_counts,
      SAFE_CAST(REGEXP_EXTRACT(JSON_QUERY(p.data,'$.created_date_n_time'),
        r'"?\\$date"?\\s*:\\s*(\\d+)') AS INT64)                AS created_ms,

      -- Current role (work_experiences, currently_working=true)
      (SELECT JSON_VALUE(we.data,'$.job_title')
       FROM ${tbl('main_db_cln_professionals_work_experiences')} we
       WHERE CAST(JSON_VALUE(we.data,'$.user_id') AS INT64) = CAST(JSON_VALUE(p.data,'$._id') AS INT64)
         AND JSON_VALUE(we.data,'$.currently_working') = 'true'
       ORDER BY JSON_VALUE(we.data,'$.start_date') DESC LIMIT 1) AS current_role,

      (SELECT JSON_VALUE(we.data,'$.company_name')
       FROM ${tbl('main_db_cln_professionals_work_experiences')} we
       WHERE CAST(JSON_VALUE(we.data,'$.user_id') AS INT64) = CAST(JSON_VALUE(p.data,'$._id') AS INT64)
         AND JSON_VALUE(we.data,'$.currently_working') = 'true'
       ORDER BY JSON_VALUE(we.data,'$.start_date') DESC LIMIT 1) AS current_company,

      -- Profile image (FK=user_row_id, skip type=3 placeholders)
      (SELECT JSON_VALUE(pi.data,'$.profile_image')
       FROM ${tbl('main_db_cln_professionals_profile_images')} pi
       WHERE CAST(JSON_VALUE(pi.data,'$.user_row_id') AS INT64) = CAST(JSON_VALUE(p.data,'$._id') AS INT64)
         AND JSON_VALUE(pi.data,'$.profile_image_type') != '3'
       ORDER BY CAST(JSON_VALUE(pi.data,'$._id') AS INT64) DESC LIMIT 1) AS profile_image,

      -- Social presence flags (flat column structure — no social_type)
      (SELECT JSON_VALUE(sl.data,'$.twitter') IS NOT NULL
         AND JSON_VALUE(sl.data,'$.twitter') != ''
       FROM ${tbl('main_db_cln_professionals_social_links')} sl
       WHERE CAST(JSON_VALUE(sl.data,'$.user_row_id') AS INT64) = CAST(JSON_VALUE(p.data,'$._id') AS INT64)
       LIMIT 1) AS has_twitter,

      (SELECT JSON_VALUE(sl.data,'$.linkedin') IS NOT NULL
         AND JSON_VALUE(sl.data,'$.linkedin') != ''
       FROM ${tbl('main_db_cln_professionals_social_links')} sl
       WHERE CAST(JSON_VALUE(sl.data,'$.user_row_id') AS INT64) = CAST(JSON_VALUE(p.data,'$._id') AS INT64)
       LIMIT 1) AS has_linkedin,

      -- Enrichment counts (table may not exist yet)
      (SELECT COUNT(*) FROM ${tbl('Professionals_Analyst_AGENT')} ea
       WHERE ea.professional_id = CAST(JSON_VALUE(p.data,'$._id') AS STRING)
         AND ea.status = 'pending')  AS enrich_pending,
      (SELECT COUNT(*) FROM ${tbl('Professionals_Analyst_AGENT')} ea
       WHERE ea.professional_id = CAST(JSON_VALUE(p.data,'$._id') AS STRING)
         AND ea.status = 'approved') AS enrich_approved,
      (SELECT COUNT(*) FROM ${tbl('Professionals_Analyst_AGENT')} ea
       WHERE ea.professional_id = CAST(JSON_VALUE(p.data,'$._id') AS STRING)
         AND ea.status = 'merged')   AS enrich_merged

    FROM ${tbl('main_db_cln_professionals')} p
    ${enrichJoin}
    ${whereClause}
    ${enrichWhere}
    ORDER BY ${orderBy}
    LIMIT ${limit} OFFSET ${offset}
  `;

  const countQuery = `
    SELECT COUNT(*) AS total
    FROM ${tbl('main_db_cln_professionals')} p
    ${enrichJoin} ${whereClause} ${enrichWhere}
  `;

  const statsQuery = `
    SELECT
      COUNT(*)                                                         AS total,
      COUNTIF(JSON_VALUE(data,'$.login_status') = '1')                AS active,
      COUNTIF(JSON_VALUE(data,'$.account_visible_type') = '2')        AS public_visible,
      COUNTIF(COALESCE(CAST(JSON_VALUE(data,'$.profile_score') AS INT64),0) >= 1) AS has_score
    FROM ${tbl('main_db_cln_professionals')}
  `;

  try {
    const [[countRow], [dataRows], [statsRow]] = await Promise.all([
      bq.query({ query: countQuery, useLegacySql: false }),
      bq.query({ query: dataQuery,  useLegacySql: false }),
      bq.query({ query: statsQuery, useLegacySql: false }),
    ]);

    const total = parseInt(countRow[0]?.total || 0);
    const stats = statsRow[0] || {};

    const professionals = dataRows.map(r => ({
      _id:               r.id,
      full_name:         r.full_name?.trim()          || null,
      username:          r.username?.trim()           || null,
      email:             r.email?.trim()              || null,
      about_in_one_line: r.about_in_one_line?.trim()  || null,
      location:          r.location?.trim()           || null,
      country_code:      r.country_code?.trim()       || null,
      state:             r.state?.trim()              || null,
      profile_score:     parseInt(r.profile_score)    || 0,
      view_counts:       parseInt(r.view_counts)      || 0,
      login_status:      parseInt(r.login_status_raw) === 1 ? 1 : 0,
      public_view:       r.account_visible_type === '2',
      account_visible_type: parseInt(r.account_visible_type) || 0,
      approval_status:   parseInt(r.approval_status) || 0,
      claim_status:      parseInt(r.claim_status)    || 0,
      role:              r.current_role?.trim()       || null,
      current_company:   r.current_company?.trim()    || null,
      profile_image:     r.profile_image?.trim()      || null,
      has_twitter:       Boolean(r.has_twitter),
      has_linkedin:      Boolean(r.has_linkedin),
      created_on:        r.created_ms
        ? new Date(parseInt(r.created_ms)).toISOString().substring(0, 10)
        : null,
      enrichment_counts: {
        pending:  parseInt(r.enrich_pending  || 0),
        approved: parseInt(r.enrich_approved || 0),
        merged:   parseInt(r.enrich_merged   || 0),
      },
    }));

    return res.status(200).json({
      professionals,
      total,
      page,
      pages: Math.ceil(total / limit),
      stats: {
        total:    parseInt(stats.total          || 0),
        active:   parseInt(stats.active         || 0),
        public:   parseInt(stats.public_visible || 0),
        enriched: parseInt(stats.has_score      || 0),
      },
    });
  } catch (err) {
    console.error('[agent-professionals] error:', err.message);
    return res.status(500).json({ error: err.message });
  }
};
