/**
 * api/ai-proxy.js
 * POST /api/ai-proxy
 *
 * Proxies requests from the browser to Anthropic Claude API.
 * Tries to inject live BigQuery context (via ai-context.js) but
 * NEVER crashes if context injection fails — the AI call always goes through.
 *
 * ENV VARS REQUIRED:
 *   ANTHROPIC_API_KEY
 *
 * ENV VARS OPTIONAL (for BQ context injection):
 *   GOOGLE_SERVICE_ACCOUNT_JSON
 */

// Safe require — if ai-context.js or @google-cloud/bigquery fails, ignore it
let buildContext = null;
try {
  buildContext = require('./ai-context').buildContext;
} catch (_) {
  // ai-context.js unavailable — proxy still works without context injection
}

module.exports = async function handler(req, res) {
  res.setHeader('Access-Control-Allow-Origin',  '*');
  res.setHeader('Access-Control-Allow-Methods', 'POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  if (req.method === 'OPTIONS') return res.status(200).end();
  if (req.method !== 'POST')   return res.status(405).json({ error: 'POST only' });

  const apiKey = process.env.ANTHROPIC_API_KEY;
  if (!apiKey) return res.status(500).json({ error: 'ANTHROPIC_API_KEY not configured on Vercel' });

  const body = req.body || {};
  let system = body.system || '';

  // Inject live BigQuery context — best effort, never blocks
  if (buildContext && body.project_name) {
    try {
      const ctx = await buildContext(body.project_name);
      if (ctx) system += ctx;
    } catch (_) {
      // Silently skip — AI still answers without BQ context
    }
  }

  // Strip project_name before forwarding — not an Anthropic field
  const { project_name: _drop, ...anthropicBody } = body;

  try {
    const response = await fetch('https://api.anthropic.com/v1/messages', {
      method:  'POST',
      headers: {
        'Content-Type':        'application/json',
        'x-api-key':           apiKey,
        'anthropic-version':   '2023-06-01'
      },
      body: JSON.stringify({ ...anthropicBody, system })
    });

    const data = await response.json();
    return res.status(response.status).json(data);

  } catch (err) {
    console.error('[ai-proxy] fetch error:', err.message);
    return res.status(500).json({ error: err.message });
  }
};
