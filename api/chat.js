// api/chat.js
// RAG Chatbot v3.3 — Updated for qd_cp_app_events + cp_wp_bigquery architecture

const { BigQuery } = require('@google-cloud/bigquery');

function getBigQueryClient() {
  const credentials = JSON.parse(process.env.GOOGLE_SERVICE_ACCOUNT_JSON);
  return new BigQuery({ projectId: credentials.project_id, credentials });
}

const PROJECT  = 'for-ga4-bitquery-new';
const DS_WP    = 'cp_wp_bigquery';        // articles, embedding_model, gemini_model
const DS_APP   = 'qd_cp_app_events';      // companies, FAQs, chat_logs
const LOCATION = 'us-central1';           // both datasets live here

// ── Table constants ────────────────────────────────────────────────────────────
const TBL_ARTICLES_EMBED = `${PROJECT}.${DS_WP}._articles_embedded`;
const TBL_COMPANY_EMBED  = `${PROJECT}.${DS_APP}.qd_company_embedded`;
const TBL_FAQ_EMBED      = `${PROJECT}.${DS_APP}.qd_faq_embedded`;
const TBL_COMPANY_RAW    = `${PROJECT}.${DS_APP}.qd_company_content`;
const EMBED_MODEL        = `${PROJECT}.${DS_WP}.embedding_model`;
const GEMINI_MODEL       = `${PROJECT}.${DS_WP}.gemini_model`;
const LOGS_TABLE         = `${PROJECT}.${DS_APP}.qd_chat_logs`;

// ── Ensure logs table exists ──────────────────────────────────────────────────
var tableCreated = false;
async function ensureLogsTable(bigquery) {
  if (tableCreated) return;
  try {
    await bigquery.query({
      query: `CREATE TABLE IF NOT EXISTS \`${LOGS_TABLE}\` (
        id            STRING    NOT NULL,
        question      STRING    NOT NULL,
        answer        STRING,
        response_time STRING,
        sources_articles  INT64 DEFAULT 0,
        sources_directory INT64 DEFAULT 0,
        user_ip       STRING,
        user_agent    STRING,
        created_at    TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
      )`,
      location: LOCATION
    });
    tableCreated = true;
  } catch (e) { tableCreated = true; }
}

// ── Log query to BigQuery (non-blocking) ──────────────────────────────────────
function logQuery(bigquery, data) {
  bigquery.query({
    query: `INSERT INTO \`${LOGS_TABLE}\`
      (id, question, answer, response_time, sources_articles, sources_directory, user_ip, user_agent)
      VALUES (@id, @question, @answer, @response_time, @sources_articles, @sources_directory, @user_ip, @user_agent)`,
    params: {
      id:               'chat_' + Date.now() + '_' + Math.random().toString(36).substring(2, 8),
      question:         data.question || '',
      answer:           (data.answer || '').substring(0, 5000),
      response_time:    data.responseTime || '',
      sources_articles: data.articles || 0,
      sources_directory:data.directory || 0,
      user_ip:          data.ip || '',
      user_agent:       (data.ua || '').substring(0, 500)
    },
    location: LOCATION
  }).catch(function(e) { console.error('Log failed:', e.message); });
}

// ── Main handler ──────────────────────────────────────────────────────────────
module.exports = async function handler(req, res) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  if (req.method === 'OPTIONS') return res.status(200).end();
  if (req.method !== 'POST')   return res.status(405).json({ error: 'Method not allowed' });

  var startTime = Date.now();

  try {
    var message = req.body.message;
    if (!message || typeof message !== 'string' || message.trim().length === 0)
      return res.status(400).json({ error: 'Message is required' });
    if (message.length > 1000)
      return res.status(400).json({ error: 'Message too long' });

    var bigquery = getBigQueryClient();
    var question = message.trim();

    await ensureLogsTable(bigquery);

    // Search both sources in parallel
    var results = await Promise.allSettled([
      searchArticles(bigquery, question),
      searchCompanies(bigquery, question)
    ]);
    var articleResults = results[0].status === 'fulfilled' ? results[0].value : [];
    var companyResults = results[1].status === 'fulfilled' ? results[1].value : [];

    // Build context string
    var context = '';
    if (articleResults.length > 0) {
      context += 'COINPEDIA ARTICLES:\n';
      for (var i = 0; i < articleResults.length; i++) {
        var a = articleResults[i];
        context += '- Title: ' + (a.name || '') +
          ' | Author: ' + (a.author || 'Unknown') +
          ' | Date: '   + String(a.date || '').substring(0, 10) +
          ' | URL: '    + (a.url || '') +
          ' | Content: '+ String(a.description || '').substring(0, 350) + '\n';
      }
    }
    if (companyResults.length > 0) {
      context += '\nDIRECTORY DATA:\n';
      for (var j = 0; j < companyResults.length; j++) {
        var r = companyResults[j];
        context += '- [' + String(r.source_type || '').toUpperCase() + '] ' + (r.name || '') +
          (r.location ? ' (' + r.location + ')' : '') +
          ': ' + String(r.description || '').substring(0, 350) + '\n';
      }
    }
    if (!context) context = 'No relevant information found.';

    var answer   = await generateAnswer(bigquery, question, context);
    var duration = ((Date.now() - startTime) / 1000).toFixed(1);

    // Log non-blocking
    logQuery(bigquery, {
      question: question, answer: answer,
      responseTime: duration + 's',
      articles: articleResults.length, directory: companyResults.length,
      ip: req.headers['x-forwarded-for'] || req.headers['x-real-ip'] || '',
      ua: req.headers['user-agent'] || ''
    });

    return res.status(200).json({
      answer: answer.trim(),
      responseTime: duration + 's',
      sources: { articles: articleResults.length, directory: companyResults.length }
    });
  } catch (error) {
    console.error('Chat error:', error.message);
    return res.status(500).json({ error: 'Something went wrong. Please try again.' });
  }
};

// ── Article vector search (cp_wp_bigquery) ────────────────────────────────────
async function searchArticles(bigquery, question) {
  var query = `
    SELECT
      base.post_title                              AS name,
      SUBSTR(base.clean_content, 1, 500)           AS description,
      base.post_url                                AS url,
      base.author_name                             AS author,
      CAST(base.post_date AS STRING)               AS date,
      distance,
      'article'                                    AS source_type
    FROM VECTOR_SEARCH(
      TABLE \`${TBL_ARTICLES_EMBED}\`,
      'ml_generate_embedding_result',
      (
        SELECT ml_generate_embedding_result AS embedding
        FROM ML.GENERATE_EMBEDDING(
          MODEL \`${EMBED_MODEL}\`,
          (SELECT @question AS content),
          STRUCT(TRUE AS flatten_json_output, 'RETRIEVAL_QUERY' AS task_type)
        )
      ),
      top_k => 5
    )
    ORDER BY distance ASC`;

  var [rows] = await bigquery.query({ query, params: { question }, location: LOCATION });
  return rows || [];
}

// ── Company / FAQ vector search (qd_cp_app_events) ───────────────────────────
async function searchCompanies(bigquery, question) {
  var query = `
    WITH qe AS (
      -- Embed the question once, reuse for all vector searches
      SELECT ml_generate_embedding_result AS embedding
      FROM ML.GENERATE_EMBEDDING(
        MODEL \`${EMBED_MODEL}\`,
        (SELECT @question AS content),
        STRUCT(TRUE AS flatten_json_output, 'RETRIEVAL_QUERY' AS task_type)
      )
    ),

    -- Company vector search
    vc AS (
      SELECT
        base.company_name               AS name,
        base.describe_in_one_line       AS description,
        COALESCE(base.company_location, '') AS location,
        distance,
        'company'                       AS source_type
      FROM VECTOR_SEARCH(
        TABLE \`${TBL_COMPANY_EMBED}\`, 'embedding',
        (SELECT embedding FROM qe), top_k => 5
      )
    ),

    -- FAQ vector search
    vf AS (
      SELECT
        base.faq_question               AS name,
        base.faq_answer                 AS description,
        ''                              AS location,
        distance,
        'faq'                           AS source_type
      FROM VECTOR_SEARCH(
        TABLE \`${TBL_FAQ_EMBED}\`, 'embedding',
        (SELECT embedding FROM qe), top_k => 3
      )
    ),

    -- Keyword fallback (exact company name match)
    kw AS (
      SELECT
        company_name                    AS name,
        describe_in_one_line            AS description,
        COALESCE(company_location, '')  AS location,
        0.0                             AS distance,
        'company'                       AS source_type
      FROM \`${TBL_COMPANY_RAW}\`
      WHERE LOWER(company_name) LIKE CONCAT('%', LOWER(@question), '%')
        AND company_name IS NOT NULL
      LIMIT 3
    ),

    -- Union all sources
    ar AS (
      SELECT * FROM kw
      UNION ALL SELECT * FROM vc
      UNION ALL SELECT * FROM vf
    ),

    -- Deduplicate by name, keep closest result
    dd AS (
      SELECT
        name,
        ARRAY_AGG(description  ORDER BY distance LIMIT 1)[OFFSET(0)] AS description,
        ARRAY_AGG(location     ORDER BY distance LIMIT 1)[OFFSET(0)] AS location,
        MIN(distance)                                                  AS distance,
        ARRAY_AGG(source_type  ORDER BY distance LIMIT 1)[OFFSET(0)] AS source_type
      FROM ar
      WHERE name IS NOT NULL
      GROUP BY name
    )

    SELECT * FROM dd ORDER BY distance LIMIT 8`;

  var [rows] = await bigquery.query({ query, params: { question }, location: LOCATION });
  return rows || [];
}

// ── Generate answer with Gemini (cp_wp_bigquery) ──────────────────────────────
async function generateAnswer(bigquery, question, context) {
  var query = `
    SELECT ml_generate_text_result AS raw_answer
    FROM ML.GENERATE_TEXT(
      MODEL \`${GEMINI_MODEL}\`,
      (
        SELECT CONCAT(
          'You are CoinpediaAI, the official assistant for Coinpedia — a top crypto news platform, education hub, and company directory.\\n\\n',
          'FORMATTING RULES (very important):\\n',
          '1. Use **bold** for important terms, company names, and key numbers.\\n',
          '2. Use bullet points (- item) for lists of 3+ items.\\n',
          '3. When listing news/articles, use: - **Title** — brief summary. [Read more](URL)\\n',
          '4. When comparing items, use a markdown table with | separators.\\n',
          '5. Keep paragraphs short (2-3 sentences max).\\n',
          '6. End with "This is not financial advice. DYOR." for price/investment topics.\\n',
          '7. Detect question language and respond in SAME language.\\n',
          '8. Use [Title](URL) format for all links. Never put bare URLs.\\n',
          '9. For greetings, be warm and suggest 3 things to ask.\\n\\n',
          'CONTENT RULES:\\n',
          '- ONLY use facts from SOURCES below. Never invent information.\\n',
          '- If insufficient info, say so honestly.\\n',
          '- Prioritize recent articles for news questions.\\n\\n',
          'SOURCES:\\n', @context, '\\n\\n',
          'QUESTION: ', @question, '\\n\\nRespond:'
        ) AS prompt
      ),
      STRUCT(1024 AS max_output_tokens, 0.2 AS temperature, 0.8 AS top_p)
    )`;

  var [rows] = await bigquery.query({ query, params: { context, question }, location: LOCATION });

  if (rows && rows.length && rows[0].raw_answer) {
    try {
      var raw    = rows[0].raw_answer;
      var parsed = typeof raw === 'string' ? JSON.parse(raw) : raw;
      return parsed.candidates[0].content.parts[0].text || 'Sorry, could not generate an answer.';
    } catch (e) {
      return typeof rows[0].raw_answer === 'string'
        ? rows[0].raw_answer
        : JSON.stringify(rows[0].raw_answer);
    }
  }
  return 'Sorry, I could not find an answer. Please try again.';
}
