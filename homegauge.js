// ════════════════════════════════════════════════════════════════════════════
// HOMEGAUGE (360 Degree Home Inspections) — read-only Gmail import
// ════════════════════════════════════════════════════════════════════════════
// Jaren's contract jobs for 360 Degree Home Inspections are scheduled in
// HomeGauge, which emails 360inspectionsaz.jaren@gmail.com an "Inspection
// Scheduled" (and sometimes "Appointment has been Changed") notice for every
// job. This module reads those emails (gmail.readonly) and turns them into
// rows in contract_jobs, used by the admin Mileage & Income page.
//
// Duplicates: HomeGauge often re-sends the notice for the same job (reschedule,
// change, resend). A notice counts as the SAME job when it has the same
// HomeGauge Report ID, or the same street address within 21 days with the same
// services. A visit with different services (e.g. a re-inspection) or more
// than 21 days apart is a separate job. The newest notice wins.

const crypto = require('crypto');

// ── Parsing ────────────────────────────────────────────────────────────────
function decodeEntities(s) {
  return String(s || '')
    .replace(/&nbsp;/g, ' ').replace(/&amp;/g, '&').replace(/&lt;/g, '<').replace(/&gt;/g, '>')
    .replace(/&quot;/g, '"').replace(/&#39;/g, "'").replace(/&#(\d+);/g, (m, n) => String.fromCharCode(+n));
}
function htmlToLines(html) {
  const text = decodeEntities(String(html || '')
    .replace(/<style[\s\S]*?<\/style>/gi, ' ')
    .replace(/<(br|\/p|\/li|\/h\d|\/tr|\/td|\/th|\/div|li|p|h\d|tr)[^>]*>/gi, '\n')
    .replace(/<[^>]+>/g, ' '));
  return text.split('\n').map(l => l.replace(/\s+/g, ' ').trim()).filter(Boolean);
}
const MONEY = s => { const m = String(s || '').replace(/,/g, '').match(/\(?\$?\s*(\d+(?:\.\d{1,2})?)\)?/); if (!m) return null; const v = Number(m[1]); return /\(/.test(s) ? -v : v; };

function parseHomeGaugeEmail(html, subject) {
  const lines = htmlToLines(html);
  const all = lines.join('\n');
  const out = { kind: /changed/i.test(subject || '') || /Home Inspection Changed/i.test(all) ? 'changed' : 'scheduled' };

  const dt = all.match(/([A-Z][a-z]{2} \d{1,2}, \d{4}) at (\d{1,2}:\d{2} ?[AP]M)/);
  if (dt) {
    out.inspTime = dt[2].replace(/(\d)([AP]M)/, '$1 $2');
    const d = new Date(dt[1] + ' 12:00:00 GMT-0700');
    if (!isNaN(d)) out.inspDate = d.toISOString().slice(0, 10);
  }
  // Address: the Google Maps link HomeGauge puts under the date.
  const maps = String(html || '').match(/maps\.google\.com\/\?q=([^"'&<>\s]+)/i);
  if (maps) { try { out.address = decodeURIComponent(maps[1]).replace(/\s+/g, ' ').trim(); } catch (_) {} }
  if (!out.address && dt) {
    const i = lines.findIndex(l => l.includes(dt[0]));
    if (i >= 0 && lines[i + 1] && /,\s*AZ\b/i.test(lines[i + 1])) out.address = lines[i + 1];
  }
  if (out.address) {
    const c = out.address.match(/,\s*([^,]+?),\s*AZ\b/i);
    out.city = c ? c[1].trim() : null;
  }

  // Customer + agents
  const ci = lines.findIndex(l => /^Customer\(s\)$/i.test(l));
  const ai = lines.findIndex(l => /^Real Estate Professional\(s\)$/i.test(l));
  const si = lines.findIndex(l => /^Service$/i.test(l));
  if (ci >= 0) {
    const block = lines.slice(ci + 1, ai > ci ? ai : ci + 6);
    if (block[0]) out.client = block[0].replace(/\s*\([^)]*\)\s*$/, '').trim();
    const em = block.find(l => /@/.test(l)); if (em) out.clientEmail = em;
    const ph = block.find(l => /^(Mobile|Phone|Home|Work|Cell)\s*:/i.test(l)); if (ph) out.clientPhone = ph.replace(/^[^:]+:\s*/, '');
  }
  if (ai >= 0) {
    const block = lines.slice(ai + 1, si > ai ? si : ai + 8).filter(l => !/@|^(Mobile|Phone|Office|Work|Cell)\s*:/i.test(l));
    out.agents = block.map(l => l.replace(/\s*\([^)]*\)\s*$/, '').trim()).filter(Boolean).join(', ') || null;
  }

  // Services table
  const services = [];
  const re = /<td[^>]*class="serviceName"[^>]*>([^<]*(?:<(?!\/td>)[^<]*)*)<\/td>\s*<td[^>]*class="servicePrice"[^>]*>([\s\S]*?)<\/td>/gi;
  let m;
  while ((m = re.exec(String(html || '')))) {
    const name = decodeEntities(m[1].replace(/<[^>]+>/g, ' ')).replace(/\s+/g, ' ').trim();
    const price = MONEY(decodeEntities(m[2].replace(/<[^>]+>/g, '')));
    if (name) services.push({ name, price });
  }
  out.services = services;
  const tot = all.match(/Inspection Total:\s*\$?\s*([\d,]+(?:\.\d{2})?)/i);
  out.total = tot ? Number(tot[1].replace(/,/g, '')) : (services.length ? services.reduce((a, s) => a + (s.price || 0), 0) : null);

  // Same-line value only ("Report ID:" with nothing after it must not grab the next line).
  const field = (label) => { const r = all.match(new RegExp('^' + label + ':[ \\t]*([^\\n]*)$', 'mi')); return r && r[1].trim() ? r[1].trim() : null; };
  out.reportId   = field('Report ID');
  out.comments   = field('Comments');
  const sq = field('Square Footage'); out.sqft = sq && /\d/.test(sq) ? parseInt(sq.replace(/[^\d]/g, ''), 10) || null : null;
  const yb = field('Year Built');     out.yearBuilt = yb && /^\d{4}/.test(yb) ? parseInt(yb, 10) : null;
  if (out.kind === 'changed') {
    const ch = all.match(/Those changes are:\s*([^\n]+)/i);
    out.changeNote = ch ? ch[1].trim().slice(0, 300) : null;
  }
  return out;
}

// Normalised street part of an address, for duplicate matching.
function streetKey(address) {
  return String(address || '').split(',')[0].toLowerCase()
    .replace(/\b(street|st)\b\.?/g, 'st').replace(/\b(drive|dr)\b\.?/g, 'dr').replace(/\b(avenue|ave)\b\.?/g, 'ave')
    .replace(/\b(road|rd)\b\.?/g, 'rd').replace(/\b(lane|ln)\b\.?/g, 'ln').replace(/\b(place|pl)\b\.?/g, 'pl')
    .replace(/\b(court|ct)\b\.?/g, 'ct').replace(/\b(way|wy)\b\.?/g, 'way').replace(/\b(west)\b/g, 'w').replace(/\b(east)\b/g, 'e')
    .replace(/\b(north)\b/g, 'n').replace(/\b(south)\b/g, 's').replace(/[^a-z0-9]+/g, ' ').trim();
}
function serviceKey(services) {
  return (services || []).filter(s => !/discount/i.test(s.name)).map(s => s.name.toLowerCase().replace(/[^a-z0-9]+/g, ' ').trim()).sort().join('|');
}

// ── Token storage (refresh token encrypted at rest) ─────────────────────────
function keyFromSecret() {
  return crypto.createHash('sha256').update('hg-token:' + (process.env.LINK_HMAC_SECRET || process.env.ADMIN_PASSWORD || '')).digest();
}
function encrypt(text) {
  const iv = crypto.randomBytes(12);
  const c = crypto.createCipheriv('aes-256-gcm', keyFromSecret(), iv);
  const enc = Buffer.concat([c.update(text, 'utf8'), c.final()]);
  return Buffer.concat([iv, c.getAuthTag(), enc]).toString('base64');
}
function decrypt(b64) {
  const buf = Buffer.from(b64, 'base64');
  const d = crypto.createDecipheriv('aes-256-gcm', keyFromSecret(), buf.subarray(0, 12));
  d.setAuthTag(buf.subarray(12, 28));
  return Buffer.concat([d.update(buf.subarray(28)), d.final()]).toString('utf8');
}

async function initTables(pool) {
  await pool.query(`CREATE TABLE IF NOT EXISTS app_settings (key TEXT PRIMARY KEY, value TEXT, updated_at TIMESTAMPTZ DEFAULT NOW())`);
  await pool.query(`
    CREATE TABLE IF NOT EXISTS contract_jobs (
      id            SERIAL PRIMARY KEY,
      company       TEXT NOT NULL DEFAULT '360',
      report_id     TEXT,
      street_key    TEXT,
      service_key   TEXT,
      insp_date     DATE,
      insp_time     TEXT,
      address       TEXT,
      city          TEXT,
      client        TEXT,
      client_email  TEXT,
      client_phone  TEXT,
      agents        TEXT,
      services      JSONB,
      total         NUMERIC,
      sqft          INT,
      year_built    INT,
      comments      TEXT,
      change_note   TEXT,
      split_pct     INT NOT NULL DEFAULT 70,
      excluded      BOOLEAN NOT NULL DEFAULT FALSE,
      miles         NUMERIC,
      gmail_ids     JSONB NOT NULL DEFAULT '[]'::jsonb,
      notices       INT NOT NULL DEFAULT 1,
      last_email_at TIMESTAMPTZ,
      created_at    TIMESTAMPTZ DEFAULT NOW()
    )`);
  await pool.query(`CREATE INDEX IF NOT EXISTS contract_jobs_date_idx ON contract_jobs (insp_date)`);
  await pool.query(`CREATE TABLE IF NOT EXISTS hg_processed (gmail_id TEXT PRIMARY KEY, processed_at TIMESTAMPTZ DEFAULT NOW(), note TEXT)`);
}

async function saveRefreshToken(pool, token, email) {
  await pool.query(`INSERT INTO app_settings (key, value, updated_at) VALUES ('hg_gmail_token', $1, NOW())
                    ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()`, [encrypt(token)]);
  await pool.query(`INSERT INTO app_settings (key, value, updated_at) VALUES ('hg_gmail_account', $1, NOW())
                    ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()`, [email || '']);
}
async function getStatus(pool) {
  const r = await pool.query(`SELECT key, value, updated_at FROM app_settings WHERE key IN ('hg_gmail_token','hg_gmail_account','hg_last_sync','hg_last_error')`);
  const o = {}; r.rows.forEach(x => { o[x.key] = x; });
  return {
    connected: !!o.hg_gmail_token,
    account: o.hg_gmail_account ? o.hg_gmail_account.value : null,
    lastSync: o.hg_last_sync ? o.hg_last_sync.value : null,
    lastError: o.hg_last_error ? o.hg_last_error.value : null,
  };
}
async function setSetting(pool, key, value) {
  await pool.query(`INSERT INTO app_settings (key, value, updated_at) VALUES ($1, $2, NOW())
                    ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = NOW()`, [key, value]);
}

// Merge one parsed notice into contract_jobs.
async function upsertJob(pool, p, gmailId, emailDate) {
  if (!p.inspDate || !p.address) return 'skipped (no date/address)';
  const sk = streetKey(p.address), svk = serviceKey(p.services);
  // Same Report ID → same job. Else same street within 21 days with the same services.
  let found = null;
  if (p.reportId) {
    found = (await pool.query('SELECT * FROM contract_jobs WHERE report_id = $1 LIMIT 1', [p.reportId])).rows[0] || null;
  }
  if (!found) {
    const cands = (await pool.query(
      `SELECT * FROM contract_jobs WHERE street_key = $1 AND ABS(insp_date - $2::date) <= 21 ORDER BY ABS(insp_date - $2::date) LIMIT 5`,
      [sk, p.inspDate])).rows;
    // A "changed" notice may change services, so it matches any same-street job nearby.
    found = cands.find(c => p.kind === 'changed' || !svk || !c.service_key || c.service_key === svk) || null;
  }
  if (found) {
    const newer = !found.last_email_at || new Date(emailDate) >= new Date(found.last_email_at);
    if (newer) {
      await pool.query(`UPDATE contract_jobs SET report_id = COALESCE($1, report_id), street_key = $2,
          service_key = CASE WHEN $3 <> '' THEN $3 ELSE service_key END, insp_date = $4, insp_time = COALESCE($5, insp_time),
          address = $6, city = COALESCE($7, city), client = COALESCE($8, client), client_email = COALESCE($9, client_email),
          client_phone = COALESCE($10, client_phone), agents = COALESCE($11, agents),
          services = CASE WHEN jsonb_array_length($12::jsonb) > 0 THEN $12::jsonb ELSE services END,
          total = COALESCE($13, total), sqft = COALESCE($14, sqft), year_built = COALESCE($15, year_built),
          comments = COALESCE($16, comments), change_note = COALESCE($17, change_note),
          miles = CASE WHEN street_key = $2 THEN miles ELSE NULL END,
          gmail_ids = gmail_ids || to_jsonb($18::text), notices = notices + 1, last_email_at = $19
        WHERE id = $20`,
        [p.reportId, sk, svk, p.inspDate, p.inspTime, p.address, p.city, p.client, p.clientEmail, p.clientPhone, p.agents,
         JSON.stringify(p.services || []), p.total, p.sqft, p.yearBuilt, p.comments, p.changeNote || null, gmailId, emailDate, found.id]);
    } else {
      await pool.query('UPDATE contract_jobs SET gmail_ids = gmail_ids || to_jsonb($1::text), notices = notices + 1 WHERE id = $2', [gmailId, found.id]);
    }
    return 'merged into job ' + found.id;
  }
  const ins = await pool.query(`INSERT INTO contract_jobs (report_id, street_key, service_key, insp_date, insp_time, address, city, client,
      client_email, client_phone, agents, services, total, sqft, year_built, comments, change_note, gmail_ids, last_email_at)
    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12::jsonb,$13,$14,$15,$16,$17, jsonb_build_array($18::text), $19) RETURNING id`,
    [p.reportId, sk, svk, p.inspDate, p.inspTime, p.address, p.city, p.client, p.clientEmail, p.clientPhone, p.agents,
     JSON.stringify(p.services || []), p.total, p.sqft, p.yearBuilt, p.comments, p.changeNote || null, gmailId, emailDate]);
  return 'new job ' + ins.rows[0].id;
}

function findHtml(payload) {
  if (!payload) return null;
  if (payload.mimeType === 'text/html' && payload.body && payload.body.data) return Buffer.from(payload.body.data, 'base64url').toString('utf8');
  for (const part of payload.parts || []) { const h = findHtml(part); if (h) return h; }
  return null;
}

// Pull every HomeGauge notice not processed yet. Oldest first so newer
// notices update older ones. Returns a summary.
async function syncHomeGauge(pool, google, oauthFactory, opts) {
  opts = opts || {};
  const st = await pool.query(`SELECT value FROM app_settings WHERE key = 'hg_gmail_token'`);
  if (!st.rows.length) return { ok: false, error: 'not connected' };
  const auth = oauthFactory();
  auth.setCredentials({ refresh_token: decrypt(st.rows[0].value) });
  const gmail = google.gmail({ version: 'v1', auth });
  const summary = { ok: true, listed: 0, processed: 0, newJobs: 0, merged: 0, skipped: 0 };
  try {
    const ids = [];
    let pageToken;
    do {
      const r = await gmail.users.messages.list({ userId: 'me', q: 'from:noreply@homegauge.com subject:("Inspection Scheduled" OR "Changed")', maxResults: 500, pageToken });
      (r.data.messages || []).forEach(m => ids.push(m.id));
      pageToken = r.data.nextPageToken;
    } while (pageToken && ids.length < 5000);
    summary.listed = ids.length;
    const done = new Set((await pool.query('SELECT gmail_id FROM hg_processed')).rows.map(r => r.gmail_id));
    // Gmail lists newest first; handle oldest first so later notices update
    // earlier ones. Small batches with a pause between reads stay under
    // Gmail's per-minute limit; each notice is saved as soon as it's read, so
    // a stop part-way loses nothing and the next run picks up where it left off.
    const todo = ids.filter(id => !done.has(id)).reverse();
    const batch = todo.slice(0, opts.limit || 60);
    for (const id of batch) {
      const m = await gmail.users.messages.get({ userId: 'me', id, format: 'full' });
      const h = {}; (m.data.payload.headers || []).forEach(x => { h[x.name.toLowerCase()] = x.value; });
      const subject = h.subject || '', date = new Date(Number(m.data.internalDate)), html = findHtml(m.data.payload);
      let note;
      try {
        const p = parseHomeGaugeEmail(html, subject);
        note = await upsertJob(pool, p, id, date.toISOString());
        if (note.startsWith('new')) summary.newJobs++; else if (note.startsWith('merged')) summary.merged++; else summary.skipped++;
      } catch (e) { note = 'error: ' + e.message; summary.skipped++; }
      await pool.query('INSERT INTO hg_processed (gmail_id, note) VALUES ($1, $2) ON CONFLICT DO NOTHING', [id, note.slice(0, 200)]);
      summary.processed++;
      await new Promise(r => setTimeout(r, opts.pauseMs == null ? 400 : opts.pauseMs));
    }
    summary.remaining = todo.length - batch.length;
    await setSetting(pool, 'hg_last_sync', new Date().toISOString());
    await setSetting(pool, 'hg_last_error', '');
  } catch (e) {
    summary.ok = false; summary.error = e.message;
    await setSetting(pool, 'hg_last_error', String(e.message).slice(0, 300)).catch(() => {});
  }
  return summary;
}

module.exports = { parseHomeGaugeEmail, streetKey, serviceKey, initTables, saveRefreshToken, getStatus, syncHomeGauge, upsertJob, encrypt, decrypt };
