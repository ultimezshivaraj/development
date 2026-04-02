// lib/fetcher.js
// Companies AI Analyst — Web content fetcher
// Tries multiple strategies per company to get maximum content

const TIMEOUT_MS = 12000;

async function fetchAllContent(company) {
  const content = {};
  const name    = company.company_name;
  const website = company.website_link;

  console.log(`[Fetcher] Fetching content for: ${name}`);

  const [wikiResult, websiteResult] = await Promise.allSettled([
    fetchWikipedia(name),
    website ? fetchWebsite(website) : Promise.resolve(null)
  ]);

  if (wikiResult.status === 'fulfilled' && wikiResult.value) {
    content.wikipedia     = wikiResult.value.extract;
    content.wikipedia_url = wikiResult.value.url;
    console.log(`[Fetcher] Wikipedia: ${content.wikipedia?.length || 0} chars`);
  } else {
    console.warn(`[Fetcher] Wikipedia failed for "${name}"`);
  }

  if (websiteResult.status === 'fulfilled' && websiteResult.value) {
    content.website     = websiteResult.value.text;
    content.website_url = websiteResult.value.url;
    console.log(`[Fetcher] Website: ${content.website?.length || 0} chars`);
  } else {
    console.warn(`[Fetcher] Website failed for "${website}"`);
  }

  // Fallback Wikipedia variations
  if (!content.wikipedia) {
    const variations = buildNameVariations(name);
    for (const variation of variations) {
      const fallback = await fetchWikipedia(variation);
      if (fallback) {
        content.wikipedia     = fallback.extract;
        content.wikipedia_url = fallback.url;
        console.log(`[Fetcher] Wikipedia fallback: "${variation}"`);
        break;
      }
    }
  }

  return content;
}

async function fetchWikipedia(title) {
  const cleanTitle = title.trim().replace(/\s+/g, '_');
  const url = `https://en.wikipedia.org/api/rest_v1/page/summary/${encodeURIComponent(cleanTitle)}`;

  try {
    const controller = new AbortController();
    const timeout    = setTimeout(() => controller.abort(), TIMEOUT_MS);
    const res = await fetch(url, {
      signal:  controller.signal,
      headers: { 'User-Agent': 'CompaniesAnalystBot/1.0', 'Accept': 'application/json' }
    });
    clearTimeout(timeout);
    if (!res.ok) return null;
    const data = await res.json();
    if (data.type === 'disambiguation' || !data.extract || data.extract.length < 50) return null;
    return {
      extract: [data.description ? `[${data.description}]` : '', data.extract].filter(Boolean).join('\n\n'),
      url:     data.content_urls?.desktop?.page || `https://en.wikipedia.org/wiki/${encodeURIComponent(cleanTitle)}`
    };
  } catch (e) {
    return null;
  }
}

async function fetchWebsite(websiteUrl) {
  let baseUrl = websiteUrl.trim();
  if (!baseUrl.startsWith('http')) baseUrl = 'https://' + baseUrl;
  baseUrl = baseUrl.replace(/\/$/, '');

  const paths = ['', '/about', '/about-us', '/company', '/en/about'];
  for (const path of paths) {
    try {
      const text = await fetchURL(baseUrl + path);
      if (text && text.length > 300) return { text: text.substring(0, 6000), url: baseUrl + path };
    } catch (e) {}
  }
  return null;
}

async function fetchURL(url) {
  const controller = new AbortController();
  const timeout    = setTimeout(() => controller.abort(), TIMEOUT_MS);
  try {
    const response = await fetch(url, {
      signal:  controller.signal,
      headers: {
        'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 Chrome/120.0.0.0 Safari/537.36',
        'Accept':     'text/html,application/xhtml+xml,*/*;q=0.8',
        'Accept-Language': 'en-US,en;q=0.5'
      },
      redirect: 'follow'
    });
    clearTimeout(timeout);
    if (!response.ok) return null;
    const html = await response.text();
    return stripHTML(html);
  } catch (e) {
    clearTimeout(timeout);
    return null;
  }
}

function stripHTML(html) {
  return html
    .replace(/<script[\s\S]*?<\/script>/gi, ' ')
    .replace(/<style[\s\S]*?<\/style>/gi,   ' ')
    .replace(/<nav[\s\S]*?<\/nav>/gi,       ' ')
    .replace(/<footer[\s\S]*?<\/footer>/gi, ' ')
    .replace(/<header[\s\S]*?<\/header>/gi, ' ')
    .replace(/<svg[\s\S]*?<\/svg>/gi,       ' ')
    .replace(/<[^>]+>/g, ' ')
    .replace(/&amp;/g,'&').replace(/&lt;/g,'<').replace(/&gt;/g,'>')
    .replace(/&nbsp;/g,' ').replace(/&#\d+;/g,' ')
    .replace(/\s+/g, ' ').trim();
}

function buildNameVariations(name) {
  const clean = name.trim();
  return [
    clean + ' (company)',
    clean + ' (cryptocurrency)',
    clean + ' (exchange)',
    clean.replace(/ foundation$/i, ''),
    clean.split(' ')[0]
  ].filter(v => v !== clean && v.length > 1);
}

function buildContextText(content) {
  const parts = [];
  if (content.wikipedia) parts.push(`=== WIKIPEDIA ===\nSource: ${content.wikipedia_url}\n${content.wikipedia}`);
  if (content.website)   parts.push(`=== WEBSITE ===\nSource: ${content.website_url}\n${content.website}`);
  return parts.join('\n\n').substring(0, 10000);
}

module.exports = { fetchAllContent, fetchWikipedia, fetchWebsite, buildContextText };
