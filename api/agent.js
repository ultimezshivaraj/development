// api/agent.js
// Companies AI Analyst v3 — clean rebuild
// Fixes: @prompt BQ parameter, no deletePendingRows (Datastream restriction)

const { BigQuery } = require('@google-cloud/bigquery');

const PROJECT       = 'for-ga4-bitquery-new';
const DS_APP        = 'qd_cp_app_events';
const DS_WP         = 'cp_wp_bigquery';
const LOCATION      = 'us-central1';
const AGENT_VERSION = 'companies-analyst-v3';
const ALL_SECTIONS  = ['about', 'details', 'funding', 'team', 'products'];

const COMPANY_TABLE = PROJECT + '.' + DS_APP + '.main_db_cln_company_lists';
const STAGING_TABLE = PROJECT + '.' + DS_APP + '.Companies_Analyst_AGENT';
const GEMINI_MODEL  = PROJECT + '.' + DS_WP  + '.gemini_model';

function getBQ() {
  var creds = JSON.parse(process.env.GOOGLE_SERVICE_ACCOUNT_JSON);
  return new BigQuery({ projectId: creds.project_id, credentials: creds });
}

function isAuthorized(req) {
  var key = process.env.ADMIN_API_KEY || 'coinpedia-admin-2026';
  return req.headers.authorization === ('Bearer ' + key);
}

module.exports = async function handler(req, res) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization');
  if (req.method === 'OPTIONS') return res.status(200).end();
  if (req.method !== 'POST')   return res.status(405).json({ error: 'Method not allowed' });
  if (!isAuthorized(req))      return res.status(401).json({ error: 'Unauthorized' });

  var t0 = Date.now();

  try {
    var company_id = req.body.company_id;
    var sections   = req.body.sections || ALL_SECTIONS;
    var dry_run    = req.body.dry_run  || false;

    if (!company_id) return res.status(400).json({ error: 'company_id is required' });

    var bq    = getBQ();
    var runId = 'run_' + Date.now() + '_' + Math.random().toString(36).substring(2, 7);

    // 1. Fetch company record
    var company = await fetchCompany(bq, company_id);
    if (!company) return res.status(404).json({ error: 'Company ' + company_id + ' not found' });
    console.log('[Agent] ' + company.company_name + ' | ' + company.website_link);

    // 2. Fetch web content
    var web     = await fetchWebContent(company);
    var context = buildContext(web);
    console.log('[Agent] Context: ' + context.length + ' chars');

    if (context.length < 100) {
      return res.status(200).json({
        success:      false,
        company_name: company.company_name,
        message:      'No web content found — Wikipedia may not have an article for this company'
      });
    }

    // 3. Extract per section via Gemini
    var stagedRows = [];
    for (var i = 0; i < sections.length; i++) {
      var sec = sections[i];
      try {
        var rows = await extractSection(bq, sec, company, web, context, runId);
        console.log('[Agent] ' + sec + ': ' + rows.length + ' rows');
        stagedRows = stagedRows.concat(rows);
      } catch (e) {
        console.error('[Agent] ' + sec + ' failed: ' + e.message);
      }
    }

    // 4. Write to staging (DML INSERT — not streaming)
    if (!dry_run && stagedRows.length > 0) {
      await insertRows(bq, stagedRows);
    }

    return res.status(200).json({
      success:       true,
      run_id:        runId,
      company_id:    company_id,
      company_name:  company.company_name,
      sections_run:  sections,
      rows_staged:   stagedRows.length,
      content_chars: context.length,
      dry_run:       dry_run,
      duration:      ((Date.now() - t0) / 1000).toFixed(1) + 's',
      preview:       dry_run ? stagedRows : undefined
    });

  } catch (err) {
    console.error('[Agent] Fatal: ' + err.message);
    return res.status(500).json({ success: false, error: err.message });
  }
};

// ── Fetch company ─────────────────────────────────────────────────────────────
async function fetchCompany(bq, company_id) {
  var q = 'SELECT'
    + " JSON_VALUE(data,'$._id')                  AS company_id,"
    + " JSON_VALUE(data,'$.company_name')         AS company_name,"
    + " JSON_VALUE(data,'$.company_url')          AS company_url,"
    + " JSON_VALUE(data,'$.website_link')         AS website_link,"
    + " JSON_VALUE(data,'$.company_description')  AS company_description,"
    + " JSON_VALUE(data,'$.describe_in_one_line') AS tagline,"
    + " JSON_VALUE(data,'$.launch_date')          AS launch_date,"
    + " JSON_VALUE(data,'$.company_size')         AS company_size,"
    + " JSON_VALUE(data,'$.valuation')            AS valuation,"
    + " JSON_VALUE(data,'$.email')                AS email,"
    + " JSON_VALUE(data,'$.company_location')     AS location,"
    + " JSON_VALUE(data,'$.primary_category')     AS category"
    + ' FROM `' + COMPANY_TABLE + '`'
    + " WHERE JSON_VALUE(data,'$._id') = @cid LIMIT 1";
  var r = await bq.query({ query: q, params: { cid: company_id }, location: LOCATION });
  return r[0][0] || null;
}

// ── Fetch Wikipedia + website ─────────────────────────────────────────────────
async function fetchWebContent(company) {
  var web = {};
  var res = await Promise.allSettled([
    fetchWikipedia(company.company_name),
    company.website_link ? fetchWebsite(company.website_link) : Promise.resolve(null)
  ]);

  if (res[0].status === 'fulfilled' && res[0].value) {
    web.wiki     = res[0].value.text;
    web.wiki_url = res[0].value.url;
    console.log('[Fetch] Wiki: ' + web.wiki.length + ' chars');
  }
  if (res[1].status === 'fulfilled' && res[1].value) {
    web.site     = res[1].value.text;
    web.site_url = res[1].value.url;
    console.log('[Fetch] Site: ' + web.site.length + ' chars');
  }

  // Wikipedia fallback variations
  if (!web.wiki) {
    var tries = [
      company.company_name + ' (company)',
      company.company_name + ' (cryptocurrency)',
      company.company_name + ' (exchange)',
      company.company_name.replace(/ foundation$/i, ''),
      company.company_name.split(' ')[0]
    ];
    for (var i = 0; i < tries.length; i++) {
      if (tries[i] === company.company_name) continue;
      var r = await fetchWikipedia(tries[i]);
      if (r) { web.wiki = r.text; web.wiki_url = r.url; break; }
    }
  }

  return web;
}

async function fetchWikipedia(name) {
  try {
    var url = 'https://en.wikipedia.org/api/rest_v1/page/summary/'
      + encodeURIComponent(name.replace(/\s+/g, '_'));
    var r = await fetch(url, { headers: { 'User-Agent': 'CoinpediaBot/3.0' } });
    if (!r.ok) return null;
    var d = await r.json();
    if (d.type === 'disambiguation' || !d.extract || d.extract.length < 50) return null;
    return {
      text: (d.description ? '[' + d.description + ']\n\n' : '') + d.extract,
      url:  (d.content_urls && d.content_urls.desktop && d.content_urls.desktop.page) || url
    };
  } catch (e) { return null; }
}

async function fetchWebsite(siteUrl) {
  var base = siteUrl.trim().replace(/\/$/, '');
  if (!base.startsWith('http')) base = 'https://' + base;
  var paths = ['', '/about', '/about-us', '/company', '/en/about'];
  for (var i = 0; i < paths.length; i++) {
    try {
      var ctrl = new AbortController();
      var t    = setTimeout(function(){ ctrl.abort(); }, 9000);
      var r    = await fetch(base + paths[i], {
        signal: ctrl.signal,
        headers: { 'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36' }
      });
      clearTimeout(t);
      if (!r.ok) continue;
      var txt = stripHTML(await r.text());
      if (txt.length > 200) return { text: txt.substring(0, 6000), url: base + paths[i] };
    } catch (e) {}
  }
  return null;
}

function stripHTML(h) {
  return h
    .replace(/<script[\s\S]*?<\/script>/gi, ' ')
    .replace(/<style[\s\S]*?<\/style>/gi, ' ')
    .replace(/<nav[\s\S]*?<\/nav>/gi, ' ')
    .replace(/<footer[\s\S]*?<\/footer>/gi, ' ')
    .replace(/<[^>]+>/g, ' ')
    .replace(/&amp;/g,'&').replace(/&lt;/g,'<').replace(/&gt;/g,'>')
    .replace(/&nbsp;/g,' ').replace(/\s+/g,' ').trim();
}

function buildContext(web) {
  var parts = [];
  if (web.wiki) parts.push('=== WIKIPEDIA ===\nSource: ' + web.wiki_url + '\n' + web.wiki);
  if (web.site) parts.push('=== WEBSITE ===\nSource: ' + web.site_url + '\n' + web.site);
  return parts.join('\n\n').substring(0, 10000);
}

// ── Extract section via Gemini (@prompt parameter — no SQL injection possible) ─
async function extractSection(bq, section, company, web, context, runId) {
  var prompt = buildPrompt(section, company, context);

  // KEY FIX: pass prompt as BQ parameter, not embedded in SQL
  // This handles ALL special chars: apostrophes, quotes, newlines, backslashes
  var q = 'SELECT ml_generate_text_result AS result'
    + ' FROM ML.GENERATE_TEXT('
    + ' MODEL `' + GEMINI_MODEL + '`,'
    + ' (SELECT @prompt AS prompt),'
    + ' STRUCT(2000 AS max_output_tokens, 0.1 AS temperature, 0.8 AS top_p)'
    + ')';

  var rows = await bq.query({ query: q, params: { prompt: prompt }, location: LOCATION });
  var raw  = rows[0] && rows[0][0] && rows[0][0].result;
  if (!raw) return [];

  var parsed = parseGemini(raw);
  if (!Array.isArray(parsed)) return [];

  var isStruct = (section === 'funding' || section === 'team' || section === 'products');
  var srcUrl   = web.wiki_url || web.site_url || null;

  return parsed.map(function(item) {
    return {
      id:            'agent_' + Date.now() + '_' + Math.random().toString(36).substring(2, 8),
      company_id:    company.company_id,
      company_name:  company.company_name,
      company_url:   company.company_url || slugify(company.company_name),
      section:       section,
      field_name:    item.field_name  || null,
      current_value: getField(company, item.field_name),
      agent_value:   !isStruct ? (item.value || null)              : null,
      agent_data:    isStruct  ? JSON.stringify(item.data || item) : null,
      source_url:    item.source_url  || srcUrl,
      source_name:   item.source_name || (item.source_url && item.source_url.indexOf('wikipedia') >= 0 ? 'wikipedia' : 'website'),
      confidence:    typeof item.confidence === 'number' ? item.confidence : 0.7,
      agent_version: AGENT_VERSION,
      run_id:        runId
    };
  }).filter(function(r) { return r.agent_value || r.agent_data; });
}

function parseGemini(raw) {
  try {
    var parsed = typeof raw === 'string' ? JSON.parse(raw) : raw;
    var text = '';
    if (parsed && parsed.candidates && parsed.candidates[0] &&
        parsed.candidates[0].content && parsed.candidates[0].content.parts) {
      text = parsed.candidates[0].content.parts[0].text || '';
    } else if (typeof raw === 'string') {
      text = raw;
    }
    var clean = text.replace(/```json\s*/g,'').replace(/```\s*/g,'').trim();
    var s = clean.indexOf('['), e = clean.lastIndexOf(']');
    if (s < 0 || e < 0) return [];
    return JSON.parse(clean.substring(s, e + 1));
  } catch(e) { return []; }
}

// ── Build prompts ─────────────────────────────────────────────────────────────
function buildPrompt(section, company, context) {
  var base = 'You are Companies AI Analyst for Coinpedia.\n'
    + 'Company: ' + company.company_name + '\n'
    + 'Website: ' + (company.website_link || 'unknown') + '\n'
    + 'Category: ' + (company.category || 'crypto') + '\n\n'
    + 'SOURCE CONTENT:\n' + context + '\n\n'
    + 'RULES: Only use data from the source above. Never invent data. '
    + 'Return ONLY a raw JSON array, no markdown, no backticks.\n\n';

  if (section === 'about') return base
    + 'Extract description fields:\n'
    + '[{"field_name":"company_description","value":"2-4 factual sentences about what company does, when founded, key metric","source_url":"URL","source_name":"wikipedia or website","confidence":0.90},'
    + '{"field_name":"tagline","value":"one line under 100 chars","source_url":"URL","source_name":"wikipedia or website","confidence":0.85}]';

  if (section === 'details') return base
    + 'Extract company details (only include fields found in content):\n'
    + '[{"field_name":"launch_date","value":"YYYY-MM","source_url":"URL","source_name":"wikipedia","confidence":0.90},'
    + '{"field_name":"location","value":"City, Country (use current HQ not historical)","source_url":"URL","source_name":"wikipedia","confidence":0.85},'
    + '{"field_name":"company_size","value":"one of: 1-10,11-50,51-200,201-500,501-1000,1000+","source_url":"URL","source_name":"website","confidence":0.75},'
    + '{"field_name":"valuation","value":"USD millions as number only","source_url":"URL","source_name":"wikipedia","confidence":0.70},'
    + '{"field_name":"email","value":"email@company.com","source_url":"URL","source_name":"website","confidence":0.95}]';

  if (section === 'funding') return base
    + 'Extract funding rounds. Return [] if none found:\n'
    + '[{"field_name":"funding_round","data":{"investor_name":"Name","investor_category":"VC or Angel or Corporate","funding_type":"Seed or Series A or Series B","funding_date":"YYYY-MM","amount":"15000000","currency":"USD","invested_by":"Investor1, Investor2"},"source_url":"URL","source_name":"wikipedia","confidence":0.85}]';

  if (section === 'team') return base
    + 'Extract founders and C-suite (max 8). Return [] if none found:\n'
    + '[{"field_name":"team_member","data":{"full_name":"Name","role":"CEO and Co-founder","member_type":"board or team","linkedin_url":"URL or null","twitter_url":"URL or null"},"source_url":"URL","source_name":"website","confidence":0.90}]';

  if (section === 'products') return base
    + 'Extract main products/services (max 8). Return [] if none found:\n'
    + '[{"field_name":"product","data":{"product_name":"Name","product_description":"one sentence max 100 chars","product_url":"URL or null","product_category":"Exchange or Wallet or DeFi or Analytics"},"source_url":"URL","source_name":"website","confidence":0.85}]';

  return base + 'Extract key information as a JSON array.';
}

// ── DML INSERT to staging (not streaming — immediately updateable) ─────────────
async function insertRows(bq, rows) {
  if (!rows.length) return;

  function esc(v) {
    if (v == null) return 'NULL';
    return "'" + String(v).replace(/'/g, "''").substring(0, 5000) + "'";
  }
  function escJ(v) {
    if (v == null) return 'NULL';
    return "JSON '" + String(v).replace(/'/g, "''") + "'";
  }

  var vals = rows.map(function(r) {
    var conf = r.confidence != null ? r.confidence : 'NULL';
    return '(' + [
      esc(r.id), esc(r.company_id), esc(r.company_name), esc(r.company_url),
      esc(r.section), esc(r.field_name),
      esc(r.current_value), esc(r.agent_value),
      escJ(r.agent_data),
      esc(r.source_url), esc(r.source_name),
      conf, "'pending'", 'NULL', 'NULL', 'NULL', 'NULL',
      'CURRENT_TIMESTAMP()',
      esc(r.agent_version), esc(r.run_id)
    ].join(',') + ')';
  });

  var q = 'INSERT INTO `' + STAGING_TABLE + '`'
    + ' (id,company_id,company_name,company_url,section,field_name,'
    + '  current_value,agent_value,agent_data,source_url,source_name,'
    + '  confidence,status,reviewed_by,final_value,review_notes,reviewed_at,'
    + '  created_at,agent_version,run_id)'
    + ' VALUES ' + vals.join(',\n');

  var job = await bq.createQueryJob({ query: q, location: LOCATION });
  await job[0].getQueryResults({ maxResults: 0 });
  console.log('[Agent] Inserted ' + rows.length + ' rows');
}

// ── Helpers ───────────────────────────────────────────────────────────────────
function slugify(n) { return (n||'').toLowerCase().replace(/[^a-z0-9]+/g,'-').replace(/^-|-$/g,''); }
function getField(c, f) {
  return ({ company_description:c.company_description, tagline:c.tagline,
    launch_date:c.launch_date, company_size:c.company_size,
    valuation:c.valuation, email:c.email, location:c.location })[f] || null;
}
