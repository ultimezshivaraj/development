// api/agent-company-detail.js
// Full detail for a single company — called when a row is expanded in companies.html
// GET /api/agent-company-detail?company_id=1291
// Returns: all company fields, full team list, all funding rounds, all products, all social links, full enrichment history

const { BigQuery } = require('@google-cloud/bigquery');

const PROJECT        = 'for-ga4-bitquery-new';
const DS_APP         = 'qd_cp_app_events';
const LOCATION       = 'us-central1';
const T_CO           = PROJECT + '.' + DS_APP + '.main_db_cln_company_lists';
const T_PROS         = PROJECT + '.' + DS_APP + '.main_db_cln_professionals';
const T_WE           = PROJECT + '.' + DS_APP + '.main_db_cln_professionals_work_experiences';
const T_MR           = PROJECT + '.' + DS_APP + '.main_db_cln_professionals_manual_retrievals';
const T_PI           = PROJECT + '.' + DS_APP + '.main_db_cln_professionals_profile_images';
const T_SL           = PROJECT + '.' + DS_APP + '.main_db_cln_professionals_social_links';
const T_FUNDING      = PROJECT + '.' + DS_APP + '.main_db_cln_funding_investment_lists';
const T_FUND_CAT     = PROJECT + '.' + DS_APP + '.main_db_cln_static_company_funding_rounds';
const T_CMR          = PROJECT + '.' + DS_APP + '.main_db_cln_company_manual_retrievals';
const T_FUND_INV_CAT = PROJECT + '.' + DS_APP + '.main_db_cln_static_funding_investor_types';
const T_REVENUE      = PROJECT + '.' + DS_APP + '.main_db_cln_company_revenue_details';
const T_PRODUCTS     = PROJECT + '.' + DS_APP + '.main_db_cln_company_products';
const T_SOCIAL       = PROJECT + '.' + DS_APP + '.main_db_cln_company_social_links';
const T_STAGING      = PROJECT + '.' + DS_APP + '.Companies_Analyst_AGENT';
const T_FOLLOWERS    = PROJECT + '.' + DS_APP + '.main_db_cln_company_followers';
const T_SUB_ADMINS   = PROJECT + '.' + DS_APP + '.main_db_cln_sub_admins';
const T_ADMINS       = PROJECT + '.' + DS_APP + '.main_db_cln_admins';   

function getBQ() {
  var creds = JSON.parse(process.env.GOOGLE_SERVICE_ACCOUNT_JSON);
  return new BigQuery({ projectId: creds.project_id, credentials: creds });
}

function isAuthorized(req) {
  var adminKey    = process.env.ADMIN_API_KEY    || 'coinpedia-admin-2026';
  var employeeKey = process.env.EMPLOYEE_API_KEY || 'coinpedia-team-2026';
  var auth        = req.headers.authorization;
  return auth === ('Bearer ' + adminKey) || auth === ('Bearer ' + employeeKey);
}

function safeRows(result) {
  return result.status === 'fulfilled' ? (result.value[0] || []) : [];
}

module.exports = async function handler(req, res) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization');
  if (req.method === 'OPTIONS') return res.status(200).end();
  if (req.method !== 'GET')    return res.status(405).json({ error: 'Method not allowed' });
  if (!isAuthorized(req))      return res.status(401).json({ error: 'Unauthorized' });

  var company_id = (req.query.company_id || '').trim();
  if (!company_id) return res.status(400).json({ error: 'company_id is required' });

  var t0  = Date.now();
  var bq  = getBQ();
  var cid = company_id.replace(/'/g, "''");

  // ── 1. Full company record ────────────────────────────────────────────────
  var T_COUNTRIES = PROJECT + '.' + DS_APP + '.main_db_cln_static_countries';
  var T_BIZ_MODEL = PROJECT + '.' + DS_APP + '.main_db_cln_static_company_business_models';

  var coQuery = [
    'SELECT',
    // Identity
    "  JSON_VALUE(co.data,'$._id')                        AS company_id,",
    "  JSON_VALUE(co.data,'$.company_name')               AS company_name,",
    "  JSON_VALUE(co.data,'$.company_id')                 AS company_url,",
    "  JSON_VALUE(co.data,'$.website_link')               AS website,",
    "  CASE WHEN JSON_VALUE(co.data,'$.company_logo') IS NOT NULL AND JSON_VALUE(co.data,'$.company_logo') != ''",
    "    THEN CONCAT('https://image.coinpedia.org/app_uploads/company_logo/', JSON_VALUE(co.data,'$.company_logo'))",
    "    ELSE NULL END                                     AS profile_image,",
    // Categories
    "  JSON_VALUE(bm.data,'$.business_name')              AS primary_category,",
    "  JSON_VALUE(co.data,'$.business_model_id')          AS secondary_category_ids,",
    "  JSON_VALUE(bm.data,'$.business_id')                AS company_type,",
    // About
    "  JSON_VALUE(co.data,'$.company_location')           AS location,",
    "  JSON_VALUE(co.data,'$.city')                       AS city,",
    "  JSON_VALUE(co.data,'$.state')                      AS state,",
    "  JSON_VALUE(co.data,'$.about_company')              AS company_description,",
    "  JSON_VALUE(co.data,'$.describe_in_one_line')       AS tagline,",
    // Dates — using REGEXP_EXTRACT to handle MongoDB $date format
    "  SAFE_CAST(REGEXP_EXTRACT(TO_JSON_STRING(JSON_QUERY(co.data,'$.established_in')), r'\"?\\$date\"?\\s*:\\s*(\\d+)') AS INT64)          AS launch_date_ms,",
    "  SAFE_CAST(REGEXP_EXTRACT(TO_JSON_STRING(JSON_QUERY(co.data,'$.created_on')), r'\"?\\$date\"?\\s*:\\s*(\\d+)') AS INT64)              AS created_at_ms,",
    "  SAFE_CAST(REGEXP_EXTRACT(TO_JSON_STRING(JSON_QUERY(co.data,'$.updated_date_n_time')), r'\"?\\$date\"?\\s*:\\s*(\\d+)') AS INT64)     AS updated_at_ms,",
    // Location
    "  JSON_VALUE(co.data,'$.headquarter')                AS address,",
    "  JSON_VALUE(co.data,'$.latitude')                   AS latitude,",
    "  JSON_VALUE(co.data,'$.longitude')                  AS longitude,",
    "  JSON_VALUE(ct.data,'$.country_name')               AS country,",
    // Company details
    "  JSON_VALUE(co.data,'$.company_size_row_id')        AS company_size,",
    "  JSON_VALUE(co.data,'$.company_email_id')           AS email,",
    "  JSON_VALUE(co.data,'$.contact_number')             AS phone,",
    "  JSON_VALUE(co.data,'$.company_valuation')          AS valuation,",
    "  JSON_VALUE(co.data,'$.nft_wallet_address')         AS nft_wallet_address,",
    // Stats
    "  CAST(JSON_VALUE(co.data,'$.profile_score')         AS INT64) AS profile_score,",
    "  CAST(JSON_VALUE(co.data,'$.view_counts')           AS INT64) AS view_count,",
    // Status flags
    "  JSON_VALUE(co.data,'$.claim_status')               AS claim_status,",
    "  JSON_VALUE(co.data,'$.approval_status')            AS approval_status,",
    "  JSON_VALUE(co.data,'$.active_status')              AS active_status,",
    // External IDs
    "  JSON_VALUE(co.data,'$.stock_symbol')               AS stock_symbol,",
    "  JSON_VALUE(co.data,'$.cmc_id')                     AS cmc_id,",
    "  JSON_VALUE(co.data,'$.coingecko_id')               AS coingecko_id,",
    // Created by — type flag + resolved name from correct table
    "  JSON_VALUE(co.data,'$.created_by_type')            AS created_by_type,",
    "  CASE",
    "    WHEN JSON_VALUE(co.data,'$.created_by_type') = '1' THEN JSON_VALUE(pro_c.data,'$.full_name')",
    "    WHEN JSON_VALUE(co.data,'$.created_by_type') = '2' THEN JSON_VALUE(adm.data,'$.full_name')",
    "    ELSE JSON_VALUE(sa.data,'$.full_name')",
    "  END AS created_by_name,",
    "  CASE",
    "    WHEN JSON_VALUE(co.data,'$.created_by_type') = '1' THEN JSON_VALUE(pro_c.data,'$.email_id')",
    "    WHEN JSON_VALUE(co.data,'$.created_by_type') = '2' THEN JSON_VALUE(adm.data,'$.email_id')",
    "    ELSE JSON_VALUE(sa.data,'$.email_id')",
    "  END AS created_by_email,",
    // Score breakdown — individual section scores
    "  CAST(JSON_VALUE(co.data,'$.basic_details_score')   AS INT64) AS score_basic,",
    "  CAST(JSON_VALUE(co.data,'$.seo_details_score')     AS INT64) AS score_seo,",
    "  CAST(JSON_VALUE(co.data,'$.social_media_score')    AS INT64) AS score_social,",
    "  CAST(JSON_VALUE(co.data,'$.team_detail_score')     AS INT64) AS score_team,",
    "  CAST(JSON_VALUE(co.data,'$.owned_product_score')   AS INT64) AS score_products,",
    "  CAST(JSON_VALUE(co.data,'$.funding_score')         AS INT64) AS score_funding,",
    "  CAST(JSON_VALUE(co.data,'$.investment_score')      AS INT64) AS score_investments,",
    "  CAST(JSON_VALUE(co.data,'$.revenue_score_score')   AS INT64) AS score_revenue,",
    "  CAST(JSON_VALUE(co.data,'$.faq_score')             AS INT64) AS score_faq,",
    "  CAST(JSON_VALUE(co.data,'$.holding_crypto_score')  AS INT64) AS score_holdings,",
    "  CAST(JSON_VALUE(co.data,'$.job_opening_score')     AS INT64) AS score_jobs",
    'FROM `' + T_CO + '` co',
    // Country name
    'LEFT JOIN `' + T_COUNTRIES + '` ct',
    "  ON JSON_VALUE(ct.data,'$._id') = JSON_VALUE(co.data,'$.country_id')",
    // Primary category
    'LEFT JOIN `' + T_BIZ_MODEL + '` bm',
    "  ON JSON_VALUE(bm.data,'$._id') = JSON_VALUE(co.data,'$.main_business_model_id')",
    // Created by sub_admin (type=0 or default)
    'LEFT JOIN `' + T_SUB_ADMINS + '` sa',
    "  ON JSON_VALUE(sa.data,'$._id') = JSON_VALUE(co.data,'$.sub_admin_row_id')",
    // Created by professional (type=1)
    'LEFT JOIN `' + T_PROS + '` pro_c',
    "  ON JSON_VALUE(co.data,'$.created_by_type') = '1'",
    "  AND JSON_VALUE(pro_c.data,'$._id') = JSON_VALUE(co.data,'$.user_row_id')",
    // Created by main admin (type=2)
    'LEFT JOIN `' + T_ADMINS + '` adm',
    "  ON JSON_VALUE(co.data,'$.created_by_type') = '2'",
    "  AND JSON_VALUE(adm.data,'$._id') = JSON_VALUE(co.data,'$.created_admin_row_id')",
    "WHERE JSON_VALUE(co.data,'$._id') = '" + cid + "'",
    'LIMIT 1'
  ].join('\n');

  // ── 1b. Secondary categories ──────────────────────────────────────────────
  var secCatQuery = `
    SELECT STRING_AGG(
      JSON_VALUE(bm.data, '$.business_name'), ', '
      ORDER BY JSON_VALUE(bm.data, '$.business_name')
    ) AS secondary_categories
    FROM \`${PROJECT}.${DS_APP}.main_db_cln_static_company_business_models\` bm
    WHERE JSON_VALUE(bm.data, '$._id') IN (
      SELECT bm_id
      FROM \`${T_CO}\`,
      UNNEST(JSON_VALUE_ARRAY(data, '$.business_model_id')) AS bm_id
      WHERE JSON_VALUE(data, '$._id') = '${cid}'
        AND bm_id != JSON_VALUE(
          (SELECT data FROM \`${T_CO}\`
           WHERE JSON_VALUE(data, '$._id') = '${cid}'
           LIMIT 1),
          '$.main_business_model_id'
        )
    )
  `;

  // ── 1c. Regulatory details ────────────────────────────────────────────────
  var T_REG_TYPES = PROJECT + '.' + DS_APP + '.main_db_cln_company_regulatory_types';
  var regulatoryQuery = [
    'SELECT',
    "  JSON_VALUE(ct.data,'$.country_name')          AS country,",
    "  JSON_VALUE(ct.data,'$.country_flag')           AS country_flag,",
    "  JSON_VALUE(rt.data,'$.regulator_type_name')    AS regulator_type,",
    "  JSON_VALUE(reg,'$.regulatory_bodies_ids')      AS body_id,",
    "  JSON_VALUE(reg,'$.regulatory_types_id')        AS type_id",
    'FROM `' + T_CO + '` co,',
    "UNNEST(JSON_QUERY_ARRAY(co.data,'$.regularities_details')) AS reg",
    'LEFT JOIN `' + T_COUNTRIES + '` ct',
    "  ON JSON_VALUE(ct.data,'$._id') = JSON_VALUE(reg,'$.country_id')",
    'LEFT JOIN `' + T_REG_TYPES + '` rt',
    "  ON JSON_VALUE(rt.data,'$._id') = JSON_VALUE(reg,'$.regulatory_types_id')",
    "WHERE JSON_VALUE(co.data,'$._id') = '" + cid + "'",
    'ORDER BY country'
  ].join('\n');

  // ── 2. Team members ───────────────────────────────────────────────────────
  function buildTeamQuery(companyRowId) {
    var crid = companyRowId.replace(/'/g, "''");
    return [
      'SELECT',
      "  JSON_VALUE(we.data, '$._id')               AS member_id,",
      "  JSON_VALUE(we.data, '$.user_row_id')        AS user_row_id,",
      "  JSON_VALUE(we.data, '$.user_account_type')  AS user_account_type,",
      "  COALESCE(NULLIF(JSON_VALUE(we.data, '$.responsibilities'),''), JSON_VALUE(we.data, '$.position')) AS role,",
      "  JSON_VALUE(we.data, '$.designation_type')   AS designation_type,",
      "  JSON_VALUE(we.data, '$.till_date_status')   AS till_date_status,",
      "  CASE",
      "    WHEN JSON_VALUE(we.data, '$.user_account_type') = '1'",
      "      THEN JSON_VALUE(p.data, '$.full_name')",
      "    WHEN JSON_VALUE(we.data, '$.user_account_type') = '2'",
      "      THEN JSON_VALUE(mr.data, '$.full_name')",
      "  END AS full_name,",
      "  CASE",
      "    WHEN JSON_VALUE(pi.data, '$.profile_image') IS NOT NULL",
      "      THEN CONCAT('https://image.coinpedia.org/app_uploads/profile/', JSON_VALUE(pi.data, '$.profile_image'))",
      "    ELSE NULL",
      "  END AS profile_image,",
      "  JSON_VALUE(sl.data, '$.linkedin')           AS linkedin_url,",
      "  JSON_VALUE(sl.data, '$.twitter')            AS twitter_url",
      'FROM `' + T_WE + '` we',
      'LEFT JOIN `' + T_PROS + '` p',
      "  ON JSON_VALUE(we.data, '$.user_account_type') = '1'",
      "  AND JSON_VALUE(we.data, '$.user_row_id') = JSON_VALUE(p.data, '$._id')",
      'LEFT JOIN `' + T_MR + '` mr',
      "  ON JSON_VALUE(we.data, '$.user_account_type') = '2'",
      "  AND JSON_VALUE(we.data, '$.user_row_id') = JSON_VALUE(mr.data, '$._id')",
      'LEFT JOIN `' + T_PI + '` pi',
      "  ON JSON_VALUE(we.data, '$.user_row_id') = JSON_VALUE(pi.data, '$.user_row_id')",
      'LEFT JOIN `' + T_SL + '` sl',
      "  ON JSON_VALUE(we.data, '$.user_row_id') = JSON_VALUE(sl.data, '$.user_row_id')",
      "WHERE JSON_VALUE(we.data, '$.company_row_id') = '" + crid + "'",
      "  AND JSON_VALUE(we.data, '$.verified_status') = 'true'",
      "  AND JSON_VALUE(we.data, '$.public_view') = 'true'",
      "  AND (",
      "    JSON_VALUE(we.data, '$.user_account_type') = '2'",
      "    OR (",
      "      JSON_VALUE(we.data, '$.user_account_type') = '1'",
      "      AND JSON_VALUE(p.data, '$.login_status') = '1'",
      "    )",
      "  )",
      "ORDER BY",
      "  CASE JSON_VALUE(we.data, '$.designation_type')",
      "    WHEN '2' THEN 1",
      "    WHEN '1' THEN 2",
      "    ELSE 3 END,",
      "  CASE",
      "    WHEN JSON_VALUE(we.data, '$.user_account_type') = '1'",
      "      THEN JSON_VALUE(p.data, '$.full_name')",
      "    WHEN JSON_VALUE(we.data, '$.user_account_type') = '2'",
      "      THEN JSON_VALUE(mr.data, '$.full_name')",
      "  END",
      'LIMIT 100'
    ].join('\n');
  }

  // ── 3. Funding rounds received ────────────────────────────────────────────
  var fundingQuery = [
    'SELECT',
    "  SAFE.JSON_VALUE(fil.data, '$._id')           AS round_id,",
    "  SAFE.JSON_VALUE(fil.data, '$.amount')         AS amount,",
    "  SAFE.JSON_VALUE(cat.data, '$.category_name')  AS funding_type,",
    "  FORMAT_TIMESTAMP('%Y-%m-%d', COALESCE(",
    "    TIMESTAMP_MILLIS(SAFE_CAST(SAFE.JSON_VALUE(fil.data, '$.announcement_date.\"$date\"') AS INT64)),",
    "    TIMESTAMP_MILLIS(SAFE_CAST(SAFE.JSON_VALUE(fil.data, '$.announcement_date') AS INT64))",
    "  )) AS funding_date,",
    "  CASE",
    "    WHEN SAFE.JSON_VALUE(fil.data, '$.investor_type') = '1' THEN 'Professional'",
    "    WHEN SAFE.JSON_VALUE(fil.data, '$.investor_type') = '2' THEN 'Company'",
    "  END AS investor_type,",
    "  CASE",
    "    WHEN SAFE.JSON_VALUE(fil.data, '$.investor_type') = '1' AND SAFE.JSON_VALUE(fil.data, '$.investor_registered_type') = '2'",
    "      THEN SAFE.JSON_VALUE(pmr.data, '$.full_name')",
    "    WHEN SAFE.JSON_VALUE(fil.data, '$.investor_type') = '1'",
    "      THEN SAFE.JSON_VALUE(p.data, '$.full_name')",
    "    WHEN SAFE.JSON_VALUE(fil.data, '$.investor_type') = '2' AND SAFE.JSON_VALUE(fil.data, '$.investor_registered_type') = '2'",
    "      THEN SAFE.JSON_VALUE(cmr.data, '$.company_name')",
    "    WHEN SAFE.JSON_VALUE(fil.data, '$.investor_type') = '2'",
    "      THEN SAFE.JSON_VALUE(cl.data, '$.company_name')",
    "  END AS investor_name",
    'FROM `' + T_FUNDING + '` fil',
    'LEFT JOIN `' + T_FUND_CAT + '` cat',
    "  ON SAFE.JSON_VALUE(cat.data, '$._id') = SAFE.JSON_VALUE(fil.data, '$.category_row_id')",
    'LEFT JOIN `' + T_PROS + '` p',
    "  ON SAFE.JSON_VALUE(fil.data, '$.investor_type') = '1'",
    "  AND IFNULL(SAFE.JSON_VALUE(fil.data, '$.investor_registered_type'), '1') != '2'",
    "  AND SAFE.JSON_VALUE(fil.data, '$.investor_row_id') = SAFE.JSON_VALUE(p.data, '$._id')",
    'LEFT JOIN `' + T_MR + '` pmr',
    "  ON SAFE.JSON_VALUE(fil.data, '$.investor_type') = '1'",
    "  AND SAFE.JSON_VALUE(fil.data, '$.investor_registered_type') = '2'",
    "  AND SAFE.JSON_VALUE(fil.data, '$.investor_row_id') = SAFE.JSON_VALUE(pmr.data, '$._id')",
    'LEFT JOIN `' + T_CO + '` cl',
    "  ON SAFE.JSON_VALUE(fil.data, '$.investor_type') = '2'",
    "  AND IFNULL(SAFE.JSON_VALUE(fil.data, '$.investor_registered_type'), '1') != '2'",
    "  AND SAFE.JSON_VALUE(fil.data, '$.investor_row_id') = SAFE.JSON_VALUE(cl.data, '$._id')",
    'LEFT JOIN `' + T_CMR + '` cmr',
    "  ON SAFE.JSON_VALUE(fil.data, '$.investor_type') = '2'",
    "  AND SAFE.JSON_VALUE(fil.data, '$.investor_registered_type') = '2'",
    "  AND SAFE.JSON_VALUE(fil.data, '$.investor_row_id') = SAFE.JSON_VALUE(cmr.data, '$._id')",
    "WHERE SAFE.JSON_VALUE(fil.data, '$.funds_raised_company_row_id') = '" + cid + "'",
    "  AND SAFE.JSON_VALUE(fil.data, '$.verified_status') = '1'",
    'ORDER BY funding_date DESC',
    'LIMIT 50'
  ].join('\n');

  // ── 4. Products ───────────────────────────────────────────────────────────
  var productsQuery = [
    'SELECT',
    "  JSON_VALUE(data,'$._id')                 AS product_id,",
    "  JSON_VALUE(data,'$.product_name')         AS product_name,",
    "  JSON_VALUE(data,'$.product_description')  AS product_description,",
    "  JSON_VALUE(data,'$.product_url')          AS product_url,",
    "  JSON_VALUE(data,'$.product_category')     AS product_category",
    'FROM `' + T_PRODUCTS + '`',
    "WHERE JSON_VALUE(data,'$.company_id') = '" + cid + "'",
    "ORDER BY JSON_VALUE(data,'$.product_name')",
    'LIMIT 50'
  ].join('\n');

  // ── 5. Social links ───────────────────────────────────────────────────────
  var socialQuery = [
    'SELECT',
    "  JSON_VALUE(data,'$.twitter_url')   AS twitter_url,",
    "  JSON_VALUE(data,'$.linkedin_url')  AS linkedin_url,",
    "  JSON_VALUE(data,'$.github_url')    AS github_url,",
    "  JSON_VALUE(data,'$.telegram_url')  AS telegram_url,",
    "  JSON_VALUE(data,'$.discord_url')   AS discord_url,",
    "  JSON_VALUE(data,'$.reddit_url')    AS reddit_url,",
    "  JSON_VALUE(data,'$.youtube_url')   AS youtube_url,",
    "  JSON_VALUE(data,'$.medium_url')    AS medium_url,",
    "  JSON_VALUE(data,'$.instagram_url') AS instagram_url",
    'FROM `' + T_SOCIAL + '`',
    "WHERE JSON_VALUE(data,'$.company_id') = '" + cid + "'",
    'LIMIT 1'
  ].join('\n');

  // ── 6. Enrichment history ─────────────────────────────────────────────────
  var enrichQuery = [
    'SELECT',
    '  id, section, field_name,',
    '  current_value, agent_value, final_value,',
    '  agent_data, source_url, source_name,',
    '  confidence, status, reviewed_by,',
    '  review_notes, reviewed_at, created_at,',
    '  run_id, agent_version',
    'FROM `' + T_STAGING + '`',
    "WHERE company_id = '" + cid + "'",
    'ORDER BY created_at DESC',
    'LIMIT 200'
  ].join('\n');

  // ── 7. Investments made ───────────────────────────────────────────────────
  var investmentsQuery = [
    'SELECT',
    "  JSON_VALUE(fil.data, '$._id')                  AS round_id,",
    "  JSON_VALUE(fil.data, '$.amount')                AS amount,",
    "  JSON_VALUE(cat.data, '$.category_name')         AS investment_round,",
    "  JSON_VALUE(icat.data, '$.category_name')        AS investor_category,",
    "  FORMAT_TIMESTAMP('%Y-%m-%d', COALESCE(",
    "    TIMESTAMP_MILLIS(SAFE_CAST(SAFE.JSON_VALUE(fil.data, '$.announcement_date.\"$date\"') AS INT64)),",
    "    TIMESTAMP_MILLIS(SAFE_CAST(SAFE.JSON_VALUE(fil.data, '$.announcement_date') AS INT64))",
    "  )) AS invested_on,",
    "  CASE",
    "    WHEN JSON_VALUE(fil.data, '$.funds_raised_registered_type') = '2'",
    "      THEN JSON_VALUE(fcmr.data, '$.company_name')",
    "    ELSE JSON_VALUE(fc.data, '$.company_name')",
    "  END AS funded_company_name,",
    "  CASE",
    "    WHEN JSON_VALUE(fil.data, '$.funds_raised_registered_type') != '2'",
    "      THEN JSON_VALUE(fc.data, '$.company_url')",
    "    ELSE NULL",
    "  END AS funded_company_url,",
    "  CASE",
    "    WHEN JSON_VALUE(fil.data, '$.funds_raised_registered_type') != '2'",
    "      THEN JSON_VALUE(fc.data, '$.profile_image')",
    "    ELSE NULL",
    "  END AS funded_company_logo",
    'FROM `' + T_FUNDING + '` fil',
    'LEFT JOIN `' + T_FUND_CAT + '` cat',
    "  ON JSON_VALUE(cat.data, '$._id') = JSON_VALUE(fil.data, '$.category_row_id')",
    'LEFT JOIN `' + T_FUND_INV_CAT + '` icat',
    "  ON JSON_VALUE(icat.data, '$._id') = JSON_VALUE(fil.data, '$.investor_category_row_id')",
    'LEFT JOIN `' + T_CO + '` fc',
    "  ON JSON_VALUE(fil.data, '$.funds_raised_registered_type') != '2'",
    "  AND JSON_VALUE(fc.data, '$._id') = JSON_VALUE(fil.data, '$.funds_raised_company_row_id')",
    'LEFT JOIN `' + T_CMR + '` fcmr',
    "  ON JSON_VALUE(fil.data, '$.funds_raised_registered_type') = '2'",
    "  AND JSON_VALUE(fcmr.data, '$._id') = JSON_VALUE(fil.data, '$.funds_raised_company_row_id')",
    "WHERE JSON_VALUE(fil.data, '$.investor_row_id') = '" + cid + "'",
    "  AND JSON_VALUE(fil.data, '$.investor_registered_type') = '1'",
    "  AND JSON_VALUE(fil.data, '$.verified_status') = '1'",
    'ORDER BY invested_on DESC',
    'LIMIT 50'
  ].join('\n');

  // ── 8. Revenue details ────────────────────────────────────────────────────
  var revenueQuery = [
    'SELECT',
    "  JSON_VALUE(data, '$._id')             AS revenue_id,",
    "  JSON_VALUE(data, '$.year')            AS year,",
    "  JSON_VALUE(data, '$.quarter')         AS quarter,",
    "  JSON_VALUE(data, '$.revenue')         AS revenue,",
    "  JSON_VALUE(data, '$.revenue_streams') AS revenue_streams",
    'FROM `' + T_REVENUE + '`',
    "WHERE JSON_VALUE(data, '$.company_row_id') = '" + cid + "'",
    'ORDER BY',
    "  CAST(JSON_VALUE(data, '$.year') AS INT64) DESC,",
    "  CAST(JSON_VALUE(data, '$.quarter') AS INT64) ASC",
    'LIMIT 50'
  ].join('\n');

  // ── 9. Followers count ────────────────────────────────────────────────────
  var followersQuery = `
    SELECT COUNT(*) AS followers_count
    FROM \`${T_FOLLOWERS}\`
    WHERE JSON_VALUE(data, '$.company_row_id') = '${cid}'
  `;

  // ── Step 1: Fetch main company record first ───────────────────────────────
  var coResult = await bq.query({ query: coQuery, location: LOCATION });
  var coRows   = coResult[0] || [];

  if (!coRows.length) {
    return res.status(404).json({ success: false, error: 'Company not found: ' + company_id });
  }

  var co        = coRows[0];
  var teamQuery = buildTeamQuery(cid);

  // ── Step 2: Run all remaining queries in parallel ─────────────────────────
  var results = await Promise.allSettled([
    bq.query({ query: teamQuery,        location: LOCATION }),  // 0
    bq.query({ query: fundingQuery,     location: LOCATION }),  // 1
    bq.query({ query: productsQuery,    location: LOCATION }),  // 2
    bq.query({ query: socialQuery,      location: LOCATION }),  // 3
    bq.query({ query: enrichQuery,      location: LOCATION }),  // 4
    bq.query({ query: investmentsQuery, location: LOCATION }),  // 5
    bq.query({ query: revenueQuery,     location: LOCATION }),  // 6
    bq.query({ query: secCatQuery,      location: LOCATION }),  // 7
    bq.query({ query: regulatoryQuery,  location: LOCATION }),  // 8
    bq.query({ query: followersQuery,   location: LOCATION })   // 9
  ]);

  var teamRows       = safeRows(results[0]);
  var fundRows       = safeRows(results[1]);
  var prodRows       = safeRows(results[2]);
  var socialRows     = safeRows(results[3]);
  var enrichRows     = safeRows(results[4]);
  var investmentRows = safeRows(results[5]);
  var revenueRows    = safeRows(results[6]);
  var secCatRows     = safeRows(results[7]);
  var regulatoryRows = safeRows(results[8]);
  var followersRows  = safeRows(results[9]);

  // ── Build social object ───────────────────────────────────────────────────
  var social = socialRows.length ? socialRows[0] : {};

  // ── Compute funding totals ────────────────────────────────────────────────
  var totalRaised = 0;
  fundRows.forEach(function(r) {
    var amt = parseFloat(r.amount);
    if (!isNaN(amt)) totalRaised += amt;
  });

  // ── Group enrichment by run_id ────────────────────────────────────────────
  var runMap = {};
  enrichRows.forEach(function(r) {
    var rid = r.run_id || 'unknown';
    if (!runMap[rid]) runMap[rid] = { run_id: rid, created_at: r.created_at, agent_version: r.agent_version, rows: [] };
    runMap[rid].rows.push(r);
  });
  var enrichHistory = Object.values(runMap).sort(function(a, b) {
    return (b.created_at || '') > (a.created_at || '') ? 1 : -1;
  });

  return res.status(200).json({
    success:    true,
    company_id: company_id,
    duration:   ((Date.now() - t0) / 1000).toFixed(2) + 's',

    company: {
      // ── Identity
      company_id:           co.company_id,
      company_name:         co.company_name,
      company_url:          co.company_url,
      website:              co.website,
      profile_image:        co.profile_image,
      live_url:             'https://app.coinpedia.org/company/' + (co.company_url || '') + '/',
      // ── Categories
      primary_category:     co.primary_category,
      secondary_categories: secCatRows.length ? secCatRows[0].secondary_categories : null,
      company_type:         co.company_type,
      // ── About
      company_description:  co.company_description
        ? co.company_description.replace(/<[^>]*>/g, ' ').replace(/\s+/g, ' ').trim()
        : null,
      tagline:              co.tagline,
      // ── Key dates
      launch_date:          co.launch_date_ms
        ? new Date(parseInt(co.launch_date_ms)).toISOString().substring(0, 10)
        : null,
      created_at:           co.created_at_ms
        ? new Date(parseInt(co.created_at_ms)).toISOString().substring(0, 10)
        : null,
      updated_at:           co.updated_at_ms
        ? new Date(parseInt(co.updated_at_ms)).toISOString().substring(0, 10)
        : null,
      // ── Created by
      created_by: {
        name:  co.created_by_name  || null,
        email: co.created_by_email || null,
        type:  co.created_by_type === '1' ? 'professional'
               : co.created_by_type === '2' ? 'admin'
               : 'sub_admin'
      },
      // ── Location
      location:             co.location   || null,
      city:                 co.city       && co.city.trim()       ? co.city.trim()       : null,
      state:                co.state      && co.state.trim()      ? co.state.trim()      : null,
      address:              co.address    && co.address.trim()    ? co.address.trim()    : null,
      latitude:             co.latitude   && co.latitude.trim()   ? parseFloat(co.latitude)  : null,
      longitude:            co.longitude  && co.longitude.trim()  ? parseFloat(co.longitude) : null,
      registration_country: co.country    || null,
      // ── Company details
      company_size:         (function(id) {
                              var map = { '1':'1-10','2':'11-50','3':'51-200','4':'201-500','5':'501-1,000','6':'1,000+' };
                              return map[String(id)] || id || null;
                            })(co.company_size),
      email:                co.email      && co.email.trim()      ? co.email.trim()      : null,
      phone:                co.phone      && co.phone.trim()      ? co.phone.trim()      : null,
      valuation:            co.valuation  ? parseFloat(co.valuation) : null,
      valuation_fmt:        co.valuation  ? (
                              parseFloat(co.valuation) >= 1e9
                                ? '$' + (parseFloat(co.valuation) / 1e9).toFixed(1) + 'B'
                                : parseFloat(co.valuation) >= 1e6
                                  ? '$' + (parseFloat(co.valuation) / 1e6).toFixed(1) + 'M'
                                  : '$' + Number(co.valuation).toLocaleString()
                            ) : null,
      nft_wallet_address:   co.nft_wallet_address && co.nft_wallet_address.trim()
                              ? co.nft_wallet_address.trim() : null,
      // ── Stats
      profile_score:        Number(co.profile_score) || 0,
      view_count:           Number(co.view_count)    || 0,
      followers_count:      followersRows.length ? parseInt(followersRows[0].followers_count) : 0,
      // ── Status flags
      claim_status:         co.claim_status    === '1' || co.claim_status    === 'true',
      approval_status:      co.approval_status === '1' || co.approval_status === 'true',
      active_status:        co.active_status   === '1' ? 'Active' : 'Inactive',
      // ── External IDs
      stock_symbol:         co.stock_symbol || null,
      cmc_id:               co.cmc_id       || null,
      coingecko_id:         co.coingecko_id || null,
      // ── Score breakdown
      score_breakdown: {
        total:        Number(co.profile_score)        || 0,
        basic:        Number(co.score_basic)          || 0,
        seo:          Number(co.score_seo)            || 0,
        social:       Number(co.score_social)         || 0,
        team:         Number(co.score_team)           || 0,
        products:     Number(co.score_products)       || 0,
        funding:      Number(co.score_funding)        || 0,
        investments:  Number(co.score_investments)    || 0,
        revenue:      Number(co.score_revenue)        || 0,
        faq:          Number(co.score_faq)            || 0,
        holdings:     Number(co.score_holdings)       || 0,
        jobs:         Number(co.score_jobs)           || 0
      }
    },

    team: teamRows.map(function(m) {
      return {
        member_id:     m.member_id,
        full_name:     m.full_name    || '—',
        role:          m.role         || '—',
        member_type:   m.designation_type === '2' ? 'board' : 'team',
        profile_image: m.profile_image || null,
        linkedin_url:  m.linkedin_url  || null,
        twitter_url:   m.twitter_url   || null
      };
    }),

    funding: {
      rounds: fundRows.map(function(r) {
        return {
          round_id:      r.round_id,
          funding_type:  r.funding_type  || '—',
          amount:        r.amount,
          investor_name: r.investor_name || '—',
          investor_type: r.investor_type || '—',
          funding_date:  r.funding_date  || '—'
        };
      }),
      total_raised: totalRaised,
      round_count:  fundRows.length
    },

    products: prodRows,
    social:   social,

    regulatory: regulatoryRows.map(function(r) {
      return {
        country:        r.country || '—',
        country_flag:   r.country_flag
          ? 'https://image.coinpedia.org/app_uploads/flags/' + r.country_flag
          : null,
        regulator_type: r.regulator_type || '—',
        body_id:        r.body_id
      };
    }),

    investments: investmentRows.map(function(r) {
      return {
        round_id:            r.round_id,
        funded_company_name: r.funded_company_name || '—',
        funded_company_url:  r.funded_company_url  || null,
        funded_company_logo: r.funded_company_logo
          ? 'https://coinpedia.org/uploads/companies/' + r.funded_company_logo
          : null,
        investment_round:    r.investment_round  || '—',
        investor_category:   r.investor_category || '—',
        amount:              r.amount,
        invested_on:         r.invested_on || '—'
      };
    }),

    revenue: revenueRows.map(function(r) {
      var qMap = { '1':'Q1','2':'Q2','3':'Q3','4':'Q4','5':'Annually' };
      var rev  = parseFloat(r.revenue) || 0;
      var revStr = rev >= 1e9 ? '$' + (rev / 1e9).toFixed(1) + 'B'
        : rev >= 1e6 ? '$' + (rev / 1e6).toFixed(0) + 'M'
        : rev > 0 ? '$' + Math.round(rev).toLocaleString() : '—';
      return {
        year:        r.year,
        quarter:     qMap[r.quarter] || r.quarter,
        revenue:     rev,
        revenue_fmt: revStr
      };
    }),

    enrichment: {
      history:        enrichHistory,
      total_rows:     enrichRows.length,
      pending_count:  enrichRows.filter(function(r) { return r.status === 'pending';  }).length,
      approved_count: enrichRows.filter(function(r) { return r.status === 'approved'; }).length,
      merged_count:   enrichRows.filter(function(r) { return r.status === 'merged';   }).length,
      rejected_count: enrichRows.filter(function(r) { return r.status === 'rejected'; }).length
    }
  });
};
