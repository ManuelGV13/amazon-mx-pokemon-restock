import { postDiscordMessage } from './discordService.js';
import { registerSecret } from '../utils/redact.js';

/**
 * Notificaciones multicanal. Envuelve a Discord y agrega dos canales sin Discord:
 *
 *  - Correo (y push de la app de GitHub): abre un *issue* en el propio repo con el
 *    GITHUB_TOKEN de Actions. GitHub manda un correo a quien tenga el repo en
 *    "Watch → All Activity". Sin secrets extra. Desactivar: NOTIFY_GITHUB_ISSUES=false.
 *  - Telegram (recomendado, instantáneo): secrets TELEGRAM_BOT_TOKEN (de @BotFather) y
 *    TELEGRAM_CHAT_ID (tu id numérico; mándale /start a tu bot primero).
 *  - WhatsApp: CallMeBot (gratis, puede tardar horas cuando está saturado). Requiere los secrets WHATSAPP_PHONE (con lada, p. ej.
 *    5215512345678) y WHATSAPP_APIKEY (lo da el bot de CallMeBot al registrarte).
 *
 * Correo, Telegram y WhatsApp solo se usan para alertas de stock (kind = 'stock'), para no
 * llenarte de avisos técnicos. Los avisos de bloqueo/descubrimiento siguen yendo a
 * Discord si lo configuras; si no, quedan solo en los logs de Actions.
 */

const env = process.env;
const githubToken = (env.GITHUB_TOKEN || '').trim();
const githubRepo = (env.GITHUB_REPOSITORY || '').trim();
const issuesEnabled = !/^(0|false|no|off)$/i.test((env.NOTIFY_GITHUB_ISSUES || 'true').trim());
const waPhone = (env.WHATSAPP_PHONE || '').replace(/[^\d]/g, '');
const waKey = (env.WHATSAPP_APIKEY || '').trim();
const tgToken = (env.TELEGRAM_BOT_TOKEN || '').trim();
const tgChat = (env.TELEGRAM_CHAT_ID || '').trim();
registerSecret(tgToken);
const sendEnabled = !/^(0|false|no|off)$/i.test((env.SEND_DISCORD || (env.CI ? 'true' : 'false')).trim());
registerSecret(waKey);
registerSecret(waPhone);

export function notifyChannels(config) {
  return {
    discord: config.discord.mode === 'bot' || config.discord.mode === 'webhook',
    githubIssue: sendEnabled && issuesEnabled && Boolean(githubToken && githubRepo),
    whatsapp: sendEnabled && Boolean(waPhone && waKey),
    telegram: sendEnabled && Boolean(tgToken && tgChat),
  };
}

/**
 * @returns {{posted: boolean, dryRun?: boolean, channels?: object}}
 * Lanza error solo si había canales configurados y TODOS fallaron (así la alerta
 * queda pendiente y se reintenta en la siguiente corrida).
 */
export async function postNotification(payload, config, logger, { kind = 'info' } = {}) {
  const ch = notifyChannels(config);
  const extra = kind === 'stock' && (ch.githubIssue || ch.whatsapp || ch.telegram);

  if (!ch.discord && !extra) {
    // Mismo comportamiento que antes (dry-run / sin configurar): no se consumen claves.
    return postDiscordMessage(payload, config, logger);
  }

  const results = {};
  const errors = [];
  const attempt = async (name, fn) => {
    try {
      await fn();
      results[name] = 'ok';
    } catch (err) {
      results[name] = 'error';
      errors.push(`${name}: ${err.message}`);
      logger?.warn(`No se pudo notificar por ${name}.`, { error: err.message });
    }
  };

  if (ch.discord) await attempt('discord', () => postDiscordMessage(payload, config, logger));
  if (kind === 'stock') {
    const text = payloadToText(payload);
    // Telegram primero: es el canal más rápido.
    if (ch.telegram) await attempt('telegram', () => sendTelegram(text));
    if (ch.githubIssue) await attempt('correo (issue de GitHub)', () => openIssue(payload, text));
    if (ch.whatsapp) await attempt('whatsapp', () => sendWhatsApp(text));
  }

  const ok = Object.values(results).some((r) => r === 'ok');
  if (!ok) throw new Error(`Ningún canal pudo notificar: ${errors.join(' | ')}`);
  logger?.info('Notificación enviada.', { kind, channels: results });
  return { posted: true, channels: results };
}

/** Texto plano a partir del payload de Discord (títulos, líneas, precio y link). */
export function payloadToText(payload) {
  const parts = [];
  for (const e of payload.embeds || []) {
    const lines = [e.title];
    const price = (e.fields || []).find((f) => f.name === 'Precio');
    if (price) lines.push(`Precio: ${price.value}`);
    const desc = String(e.description || '')
      .replace(/\[([^\]]+)\]\([^)]+\)/g, '')
      .replace(/[*_]/g, '')
      .split('\n')
      .map((l) => l.replace(/\s*·\s*$/, '').trim())
      .filter(Boolean);
    lines.push(...desc);
    if (e.url) lines.push(`Comprar: ${e.url}`);
    parts.push(lines.filter(Boolean).join('\n'));
  }
  return parts.join('\n\n') || String(payload.content || 'Restock detectado');
}

async function openIssue(payload, text) {
  const titles = (payload.embeds || []).map((e) => e.title).filter(Boolean);
  const title = (titles.length > 1 ? `${titles[0]} (+${titles.length - 1} más)` : titles[0] || 'Restock detectado').slice(0, 250);
  const res = await fetch(`https://api.github.com/repos/${githubRepo}/issues`, {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${githubToken}`,
      Accept: 'application/vnd.github+json',
      'Content-Type': 'application/json',
      'X-GitHub-Api-Version': '2022-11-28',
    },
    body: JSON.stringify({ title, body: `${text}\n\n_Cierra este issue cuando ya lo hayas revisado._` }),
    signal: AbortSignal.timeout(15_000),
  });
  if (!res.ok) throw new Error(`GitHub HTTP ${res.status}: ${(await res.text().catch(() => '')).slice(0, 200)}`);
}

async function sendTelegram(text) {
  const res = await fetch(`https://api.telegram.org/bot${tgToken}/sendMessage`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ chat_id: tgChat, text: text.slice(0, 4000), disable_web_page_preview: false }),
    signal: AbortSignal.timeout(15_000),
  });
  const body = await res.json().catch(() => ({}));
  if (!res.ok || body.ok === false) throw new Error(`Telegram HTTP ${res.status}: ${String(body.description || '').slice(0, 200)}`);
}

async function sendWhatsApp(text) {
  const url = `https://api.callmebot.com/whatsapp.php?phone=${waPhone}&apikey=${encodeURIComponent(waKey)}&text=${encodeURIComponent(text.slice(0, 1500))}`;
  const res = await fetch(url, { signal: AbortSignal.timeout(20_000) });
  const body = await res.text().catch(() => '');
  if (!res.ok || /error|invalid|not\s+active/i.test(body.slice(0, 500))) {
    throw new Error(`CallMeBot HTTP ${res.status}: ${body.replace(/<[^>]+>/g, ' ').trim().slice(0, 200)}`);
  }
  // Deja en el log lo que respondió CallMeBot (p. ej. "Message queued") para diagnosticar.
  console.log(`CallMeBot respondió: ${body.replace(/<[^>]+>/g, ' ').replace(/\s+/g, ' ').trim().slice(0, 300)}`);
}
