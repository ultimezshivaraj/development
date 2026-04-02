// api/overview.js
// Returns all overview stats in a single call using parallel BigQuery queries
// Cached for 1 hour via Upstash Redis

const { BigQuery } = require('@google-cloud/bigquery');

function getBigQueryClient() {
  const credentials = JSON.parse(process.env.GOOGLE_SERVICE_ACCOUNT_JSON);
  return new BigQuery({ projectId: credentials.project_id, credentials });
}

const REDIS_URL = process.env.UPSTASH_REDIS_REST_URL;
const REDIS_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN;

async function redisGet(key) {
  if (!REDIS_URL || !REDIS_TOKEN) return null;
  try {
    const res = await fetch(`${REDIS_URL}/get/${encodeURIComponent(key)}`, {
      headers: { Authorization: `Bearer ${REDIS_TOKEN}` }
    });
    const data = await res.json();
    if (data.result) return JSON.parse(data.result);
  } catch (e) {}
  return null;
}

async function redisSet(key, value, ttl) {
  if (!REDIS_URL || !REDIS_TOKEN) return;
  try {
    await fetch(`${REDIS_URL}/pipeline`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${REDIS_TOKEN}`, 'Content-Type': 'application/json' },
      body: JSON.stringify([['SET', key, JSON.stringify(value)], ['EXPIRE', key, ttl]])
    });
  } catch (e) {}
}

const P = 'for-ga4-bitquery-new';

const QUERIES = {

  // ===== COMPANIES =====
  companies: {
    sql: `SELECT
      COUNT(*) AS total,
      COUNTIF(active_status = 1) AS active,
      COUNTIF(active_status = 0 OR active_status IS NULL) AS inactive,
      ROUND(AVG(CASE WHEN active_status = 1 THEN profile_score END), 1) AS avg_profile_score,
      COUNTIF(active_status = 1 AND profile_score >= 70) AS good_profiles,
      COUNTIF(active_status = 1 AND profile_score >= 40 AND profile_score < 70) AS needs_work_profiles,
      COUNTIF(active_status = 1 AND profile_score < 40) AS poor_profiles,
      COUNTIF(active_status = 1 AND (company_location IS NULL OR TRIM(company_location) = '')) AS missing_location,
      COUNTIF(active_status = 1 AND created_on >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 DAY)) AS added_30d,
      COUNTIF(active_status = 1 AND created_on >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)) AS added_7d,
      SUM(CASE WHEN active_status = 1 THEN view_counts ELSE 0 END) AS total_views,
      COUNTIF(active_status = 1 AND view_counts > 1000) AS high_traffic,
      ROUND(AVG(CASE WHEN active_status = 1 THEN basic_details_score END), 1) AS avg_basic,
      ROUND(AVG(CASE WHEN active_status = 1 THEN seo_details_score END), 1) AS avg_seo,
      ROUND(AVG(CASE WHEN active_status = 1 THEN social_media_score END), 1) AS avg_social
    FROM \`${P}.app_events_mongodb.cln_company_lists\``,
    location: 'US'
  },

  company_regions: {
    sql: `SELECT
      CASE
        WHEN company_location LIKE '%United States%' OR company_location LIKE '%USA%' THEN 'USA'
        WHEN company_location LIKE '%India%' THEN 'India'
        WHEN company_location LIKE '%United Kingdom%' OR company_location LIKE '%UK%' THEN 'UK'
        WHEN company_location LIKE '%Singapore%' THEN 'Singapore'
        WHEN company_location LIKE '%Dubai%' OR company_location LIKE '%UAE%' THEN 'UAE'
        WHEN company_location IS NULL OR TRIM(company_location) = '' THEN 'Unknown'
        ELSE 'Other'
      END AS region, COUNT(*) AS count
    FROM \`${P}.app_events_mongodb.cln_company_lists\`
    WHERE active_status = 1 GROUP BY region ORDER BY count DESC LIMIT 7`,
    location: 'US'
  },

  // ===== PROFESSIONALS (cln_users) =====
  professionals: {
    sql: `SELECT
      COUNT(*) AS total,
      COUNTIF(approval_status = 1) AS approved,
      COUNTIF(approval_status = 0) AS pending_approval,
      COUNTIF(approval_status = 2) AS rejected,
      COUNTIF(pro_batch = TRUE) AS pro_verified,
      ROUND(AVG(CASE WHEN approval_status = 1 THEN profile_score END), 1) AS avg_profile_score,
      COUNTIF(approval_status = 1 AND profile_score >= 70) AS good_profiles,
      COUNTIF(approval_status = 1 AND profile_score >= 40 AND profile_score < 70) AS needs_work_profiles,
      COUNTIF(approval_status = 1 AND profile_score < 40) AS poor_profiles,
      COUNTIF(approval_status = 1 AND (location IS NULL OR TRIM(location) = '')) AS missing_location,
      SUM(CASE WHEN approval_status = 1 THEN view_counts ELSE 0 END) AS total_views,
      COUNTIF(approval_status = 1 AND view_counts > 100) AS high_traffic,
      ROUND(AVG(CASE WHEN approval_status = 1 THEN professional_detail_score END), 1) AS avg_professional_detail,
      ROUND(AVG(CASE WHEN approval_status = 1 THEN seo_details_score END), 1) AS avg_seo,
      ROUND(AVG(CASE WHEN approval_status = 1 THEN social_media_score END), 1) AS avg_social,
      ROUND(AVG(CASE WHEN approval_status = 1 THEN community_score END), 1) AS avg_community,
      ROUND(AVG(CASE WHEN approval_status = 1 THEN faq_score END), 1) AS avg_faq,
      COUNTIF(approval_status = 1 AND email_verify_status = TRUE) AS email_verified,
      COUNTIF(approval_status = 1 AND date_n_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 30 DAY)) AS joined_30d,
      COUNTIF(approval_status = 1 AND date_n_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)) AS joined_7d
    FROM \`${P}.app_events_mongodb.cln_users\``,
    location: 'US'
  },

  top_professionals: {
    sql: `SELECT full_name, user_name, about_in_one_line, profile_score, view_counts, location
    FROM \`${P}.app_events_mongodb.cln_users\`
    WHERE approval_status = 1 AND full_name IS NOT NULL
    ORDER BY view_counts DESC LIMIT 5`,
    location: 'US'
  },

  professional_seo: {
    sql: `SELECT
      COUNTIF(sd.meta_description IS NULL OR TRIM(sd.meta_description) = '') AS missing_meta,
      COUNTIF(sd.og_description IS NULL OR TRIM(sd.og_description) = '') AS missing_og,
      COUNTIF(sd.twitter IS NULL OR TRIM(sd.twitter) = '') AS missing_twitter,
      COUNTIF(sd.linkedin IS NULL OR TRIM(sd.linkedin) = '') AS missing_linkedin,
      COUNTIF(sd.website IS NULL OR TRIM(sd.website) = '') AS missing_website,
      COUNT(*) AS total_with_seo
    FROM \`${P}.app_events_mongodb.cln_users\` u
    JOIN \`${P}.app_events_mongodb.cln_professionals_seo_details\` sd
      ON u._id = sd.user_row_id
    WHERE u.approval_status = 1`,
    location: 'US'
  },

  // ===== ARTICLES =====
  articles: {
    sql: `SELECT
      COUNTIF(post_status = 'publish' AND post_type = 'post') AS published,
      COUNTIF(post_status = 'draft') AS drafts,
      COUNTIF(post_status = 'publish' AND post_type = 'post' AND LENGTH(post_content) < 500) AS thin_content,
      COUNTIF(post_status = 'publish' AND post_type = 'post' AND LENGTH(post_content) > 5000) AS long_content,
      ROUND(AVG(CASE WHEN post_status = 'publish' AND post_type = 'post' THEN LENGTH(post_content) END), 0) AS avg_length,
      COUNTIF(post_status = 'publish' AND post_type = 'post' AND CAST(post_modified AS DATE) < DATE_SUB(CURRENT_DATE(), INTERVAL 365 DAY)) AS stale_1yr,
      COUNTIF(post_status = 'publish' AND post_type = 'post' AND CAST(post_date AS DATE) >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)) AS published_30d,
      COUNTIF(post_status = 'publish' AND post_type = 'post' AND CAST(post_date AS DATE) >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)) AS published_7d,
      COUNT(DISTINCT CASE WHEN post_status = 'publish' AND post_type = 'post' THEN post_author END) AS total_authors,
      COUNTIF(post_type = 'post' AND post_name LIKE '%price-prediction%') AS prediction_articles,
      SUM(CASE WHEN post_status = 'publish' AND post_type = 'post' THEN comment_count ELSE 0 END) AS total_comments
    FROM \`${P}.cp_wp_bigquery.coinpediadatabase_wpm2_posts\``,
    location: 'us-central1'
  },

  top_authors: {
    sql: `SELECT u.display_name AS author, COUNT(*) AS articles,
      COUNTIF(CAST(p.post_date AS DATE) >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)) AS last_30d
    FROM \`${P}.cp_wp_bigquery.coinpediadatabase_wpm2_posts\` p
    JOIN \`${P}.cp_wp_bigquery.coinpediadatabase_wpm2_users\` u ON p.post_author = u.ID
    WHERE p.post_status = 'publish' AND p.post_type = 'post'
    GROUP BY author ORDER BY articles DESC LIMIT 5`,
    location: 'us-central1'
  },

  article_topics: {
    sql: `SELECT
      CASE
        WHEN post_name LIKE '%price-prediction%' THEN 'Predictions'
        WHEN post_name LIKE '%bitcoin%' OR post_name LIKE '%btc%' THEN 'Bitcoin'
        WHEN post_name LIKE '%ethereum%' OR post_name LIKE '%eth%' THEN 'Ethereum'
        WHEN post_name LIKE '%defi%' THEN 'DeFi'
        WHEN post_name LIKE '%nft%' THEN 'NFT'
        WHEN post_name LIKE '%regulation%' OR post_name LIKE '%sec%' THEN 'Regulation'
        ELSE 'Other'
      END AS topic, COUNT(*) AS count
    FROM \`${P}.cp_wp_bigquery.coinpediadatabase_wpm2_posts\`
    WHERE post_status = 'publish' AND post_type = 'post'
    GROUP BY topic ORDER BY count DESC LIMIT 7`,
    location: 'us-central1'
  },

  // ===== COURSES =====
  courses: {
    sql: `SELECT
      COUNT(*) AS total,
      COUNTIF(LENGTH(content) > 5000) AS excellent,
      COUNTIF(LENGTH(content) BETWEEN 2000 AND 5000) AS good,
      COUNTIF(LENGTH(content) BETWEEN 500 AND 2000) AS short_content,
      COUNTIF(content IS NULL OR LENGTH(content) < 500) AS very_short,
      ROUND(AVG(LENGTH(content)), 0) AS avg_length,
      COUNTIF(meta_keywords IS NULL OR TRIM(meta_keywords) = '') AS missing_keywords,
      COUNTIF(meta_description IS NULL OR TRIM(meta_description) = '') AS missing_meta,
      COUNT(DISTINCT expert_tag) AS categories
    FROM \`${P}.app_events_mongodb.cln_academy_courses\``,
    location: 'US'
  },

  // ===== CHAT =====
  chat: {
    sql: `SELECT
      COUNT(*) AS total_queries,
      COUNTIF(DATE(created_at) = CURRENT_DATE()) AS today,
      COUNTIF(DATE(created_at) >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)) AS last_7d,
      COUNTIF(DATE(created_at) >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)) AS last_30d,
      ROUND(AVG(CAST(REPLACE(response_time, 's', '') AS FLOAT64)), 2) AS avg_response_time,
      COUNT(DISTINCT DATE(created_at)) AS active_days,
      ROUND(COUNT(*) * 1.0 / NULLIF(COUNT(DISTINCT DATE(created_at)), 0), 1) AS avg_per_day
    FROM \`${P}.app_events_mongodb._chat_logs\``,
    location: 'US'
  },

  top_questions: {
    sql: `SELECT question, COUNT(*) AS times_asked
    FROM \`${P}.app_events_mongodb._chat_logs\`
    GROUP BY question ORDER BY times_asked DESC LIMIT 5`,
    location: 'US'
  },

  // ===== FACT CHECK =====
  fact_check: {
    sql: `SELECT
      COUNT(*) AS total_checked,
      ROUND(AVG(overall_score), 1) AS avg_score,
      COUNTIF(overall_score >= 8) AS good,
      COUNTIF(overall_score BETWEEN 4 AND 7) AS needs_work,
      COUNTIF(overall_score < 4) AS critical,
      COUNTIF(UPPER(TRIM(spam_flag)) = 'YES') AS spam_count,
      COUNTIF(fix_priority IN ('CRITICAL', 'HIGH') AND (fix_status IS NULL OR fix_status = 'pending')) AS pending_fixes
    FROM \`${P}.cp_wp_bigquery._fact_check_report\`
    WHERE overall_score IS NOT NULL`,
    location: 'us-central1'
  }
};

module.exports = async function handler(req, res) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization');
  if (req.method === 'OPTIONS') return res.status(200).end();

  const authHeader = req.headers.authorization;
  const adminKey = process.env.ADMIN_API_KEY || 'coinpedia-admin-2026';
  const employeeKey = process.env.EMPLOYEE_API_KEY || 'coinpedia-team-2026';
  if (authHeader !== `Bearer ${adminKey}` && authHeader !== `Bearer ${employeeKey}`) {
    return res.status(401).json({ error: 'Unauthorized' });
  }

  const startTime = Date.now();
  const fresh = req.query.fresh === 'true';

  if (!fresh) {
    const cached = await redisGet('overview:v2');
    if (cached) {
      return res.json({ ...cached, duration: `${((Date.now() - startTime) / 1000).toFixed(2)}s`, cached: true });
    }
  }

  try {
    const bigquery = getBigQueryClient();
    const queryKeys = Object.keys(QUERIES);

    const results = await Promise.allSettled(
      queryKeys.map(key => {
        const q = QUERIES[key];
        return bigquery.query({ query: q.sql, location: q.location, maximumBytesBilled: '500000000' });
      })
    );

    const arrayKeys = ['top_authors', 'top_questions', 'company_regions', 'article_topics', 'top_professionals'];
    const data = {};
    queryKeys.forEach((key, i) => {
      const r = results[i];
      if (r.status === 'fulfilled') {
        data[key] = arrayKeys.includes(key) ? r.value[0] : (r.value[0][0] || {});
      } else {
        data[key] = { error: r.reason?.message || 'Failed' };
      }
    });

    const duration = ((Date.now() - startTime) / 1000).toFixed(2);
    const response = { success: true, data, duration: `${duration}s`, cached: false, generatedAt: new Date().toISOString() };

    redisSet('overview:v2', response, 3600).catch(() => {});
    return res.json(response);

  } catch (error) {
    return res.status(500).json({ success: false, error: error.message, duration: `${((Date.now() - startTime) / 1000).toFixed(2)}s` });
  }
};
