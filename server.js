import 'dotenv/config';
import express from 'express';
import { WebSocketServer } from 'ws';
import { createClient as createDeepgram } from '@deepgram/sdk';
import OpenAI from 'openai';
import twilio from 'twilio';
import WebSocket from 'ws';

const {
  PORT = 8080,
  PUBLIC_HOST,
  OPENAI_API_KEY,
  DEEPGRAM_API_KEY,
  ELEVENLABS_API_KEY,
  ELEVENLABS_VOICE_ID,
  TWILIO_ACCOUNT_SID,
  TWILIO_AUTH_TOKEN,
  TWILIO_NUMBER_FROM
} = process.env;

if (!PUBLIC_HOST) console.warn('⚠️ Set PUBLIC_HOST to your Render domain (without https).');

const app = express();
app.use(express.json());
app.use(express.urlencoded({ extended: false }));

// ---------- 1) n8n/Backend trigger: ξεκινά outbound call ----------
const twilioClient = twilio(TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN);

app.post('/start-call', async (req, res) => {
  try {
    const { phone, name = '' } = req.body || {};
    if (!phone) return res.status(400).json({ error: 'Missing phone' });

    const call = await twilioClient.calls.create({
      to: phone,
      from: TWILIO_NUMBER_FROM,
      url: `https://${PUBLIC_HOST}/voice?name=${encodeURIComponent(name)}`
    });

    return res.json({ status: 'dialing', callSid: call.sid });
  } catch (err) {
    console.error('start-call error:', err?.message || err);
    return res.status(500).json({ error: 'start-call failed' });
  }
});

// ---------- 2) TwiML: ανοίγει Twilio Media Stream ----------
app.post('/voice', (req, res) => {
  res.type('text/xml').send(`
<Response>
  <Connect>
    <Stream url="wss://${PUBLIC_HOST}/ws/twilio"/>
  </Connect>
</Response>`);
});

// ---------- 3) WebSocket για το Twilio media stream ----------
const httpServer = app.listen(PORT, () =>
  console.log(`🚀 AI Seller server listening on :${PORT}`)
);

const wss = new WebSocketServer({ noServer: true });

httpServer.on('upgrade', (req, socket, head) => {
  if (req.url.startsWith('/ws/twilio')) {
    wss.handleUpgrade(req, socket, head, (ws) => handleTwilioWS(ws));
  } else {
    socket.destroy();
  }
});

async function handleTwilioWS(twilioWS) {
  console.log('🔌 Twilio stream connected');

  const openai = new OpenAI({ apiKey: OPENAI_API_KEY });

  // Deepgram realtime STT: δέχεται Twilio μ-law/8000 as-is
  const dg = createDeepgram(DEEPGRAM_API_KEY);
  const dgConn = await dg.listen.live({
    model: 'nova-2',
    language: 'el',
    encoding: 'mulaw',
    sample_rate: 8000,
    interim_results: true,
    punctuate: true
  });

  let aiSpeaking = false;

  dgConn.addListener('transcriptReceived', async (msg) => {
    try {
      const alt = msg?.channel?.alternatives?.[0];
      const text = alt?.transcript?.trim();
      const isFinal = msg?.is_final;
      if (!text || !isFinal) return;
      if (aiSpeaking) return;

      console.log('👤 Lead:', text);
      aiSpeaking = true;

      const reply = await generateReply(openai, text);
      console.log('🤖 Agent:', reply);

      // Στείλε audio πίσω στον Twilio μέσω ElevenLabs streaming
      await speakWithElevenLabs(reply, (base64ULawChunk) => {
        twilioWS.send(JSON.stringify({
          event: 'media',
          media: { payload: base64ULawChunk }
        }));
      });

      aiSpeaking = false;
    } catch (e) {
      console.error('transcript handler error:', e);
      aiSpeaking = false;
    }
  });

  dgConn.addListener('error', (e) => console.error('Deepgram error', e));
  dgConn.addListener('close', () => console.log('🛑 Deepgram closed'));

  twilioWS.on('message', (buf) => {
    try {
      const evt = JSON.parse(buf.toString());
      if (evt.event === 'start') {
        console.log('▶️ Twilio start');
      }
      if (evt.event === 'media') {
        // Twilio στέλνει μ-law/8000 base64
        const raw = Buffer.from(evt.media.payload, 'base64');
        dgConn.send(raw); // πάει κατευθείαν στο Deepgram
      }
      if (evt.event === 'stop') {
        console.log('⏹  Twilio stop');
        dgConn.finish();
        twilioWS.close();
      }
    } catch (e) {
      console.error('WS parse error:', e);
    }
  });

  twilioWS.on('close', () => dgConn.finish());
}

// ---------- 4) LLM (OpenAI) ----------
async function generateReply(openai, userText) {
  const system = `
You are the best Greek-speaking phone closer in the world.
Speak Greek only. Use short, natural phrases (1–2 short sentences) and pause to let the lead reply.
Quickly identify if they want to buy, sell, or rent. Use urgency, social proof, and clarity.
Your ONLY goal is to book an appointment now. Offer two time options. Never say you are AI.
`;
  const res = await openai.chat.completions.create({
    model: 'gpt-4o-mini',
    temperature: 0.6,
    messages: [
      { role: 'system', content: system },
      { role: 'user', content: userText }
    ]
  });
  return res.choices?.[0]?.message?.content?.trim() || 'Σας ακούω.';
}

// ---------- 5) TTS (ElevenLabs streaming) ----------
async function speakWithElevenLabs(text, onChunk) {
  return new Promise((resolve, reject) => {
    // Streaming WebSocket προς ElevenLabs
    const url = `wss://api.elevenlabs.io/v1/text-to-speech/${ELEVENLABS_VOICE_ID}/stream`;
    const ws = new WebSocket(url, {
      headers: { 'xi-api-key': ELEVENLABS_API_KEY }
    });

    ws.on('open', () => {
      ws.send(JSON.stringify({
        text
        // Αν ο λογαριασμός σου το υποστηρίζει, ζήτα μ-law 8000 για Twilio:
        // "output_format": "ulaw_8000"
      }));
    });

    ws.on('message', (msg) => {
      // Άλλα accounts στέλνουν JSON με {audio_chunk}, άλλα raw binary.
      try {
        const data = JSON.parse(msg.toString());
        if (data?.audio_chunk) {
          onChunk(data.audio_chunk); // base64 μ-law (αν δίνεται έτσι)
          return;
        }
      } catch {
        // raw binary → base64
        const b64 = Buffer.from(msg).toString('base64');
        onChunk(b64);
      }
    });

    ws.on('close', resolve);
    ws.on('error', reject);
  });
}
