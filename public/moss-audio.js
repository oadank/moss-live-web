// moss-audio.js：三页共用官方同构音频链路（MicFramer 20ms 上行 + Speaker 绝对时钟排程 + 10.5kHz 低通抗爆音 + client.played 回执）
(function (global) {
  'use strict';

  const MIC_RATE = 16000;
  const MIC_FRAME_MS = 20;
  const SPEAKER_RATE = 48000;
  const DEFAULT_LEAD_SECONDS = 0.16; // 实测首尔公网抖动 gapMax=136ms，160ms 预缓冲可吃掉抖动不断流
  const BACK_RESET_SECONDS = 12;

  class LowPassFIR {
    constructor(cutoff, taps = 48) {
      this.taps = taps;
      this.h = new Float32Array(taps);
      const c = (taps - 1) / 2;
      let sum = 0;
      for (let n = 0; n < taps; n++) {
        const x = n - c;
        const s = x === 0 ? 2 * cutoff : Math.sin(2 * Math.PI * cutoff * x) / (Math.PI * x);
        const w = 0.42 - 0.5 * Math.cos((2 * Math.PI * n) / (taps - 1)) + 0.08 * Math.cos((4 * Math.PI * n) / (taps - 1));
        this.h[n] = s * w;
        sum += this.h[n];
      }
      for (let n = 0; n < taps; n++) this.h[n] /= sum;
      this.history = new Float32Array(taps - 1);
    }

    process(x) {
      const n = x.length;
      if (n === 0) return new Float32Array(0);
      const t = this.taps;
      const ext = new Float32Array(t - 1 + n);
      ext.set(this.history, 0);
      ext.set(x, t - 1);
      const out = new Float32Array(n);
      for (let i = 0; i < n; i++) {
        let acc = 0;
        for (let k = 0; k < t; k++) acc += this.h[k] * ext[i + t - 1 - k];
        out[i] = acc;
      }
      this.history = ext.slice(ext.length - (t - 1));
      return out;
    }
  }

  class LinearResampler {
    constructor(inputRate, outputRate) {
      this.step = inputRate / outputRate;
      this.pos = 0;
      this.prev = 0;
      this.primed = false;
    }

    process(x) {
      if (x.length === 0) return new Float32Array(0);
      const out = [];
      let pos = this.pos;
      const last = x.length - 1;
      while (pos < last) {
        const i = Math.floor(pos);
        const frac = pos - i;
        const a = i < 0 ? this.prev : x[i];
        const b = x[i + 1];
        out.push(a + (b - a) * frac);
        pos += this.step;
      }
      this.pos = pos - x.length;
      this.prev = x[last];
      this.primed = true;
      return Float32Array.from(out);
    }
  }

  function floatToPCM16(x) {
    const out = new Int16Array(x.length);
    for (let i = 0; i < x.length; i++) {
      const v = Math.max(-1, Math.min(1, x[i]));
      out[i] = Math.round(v < 0 ? v * 0x8000 : v * 0x7fff);
    }
    return out;
  }

  function pcm16ToFloat(bytes) {
    const view = new DataView(bytes.buffer ?? bytes, bytes.byteOffset ?? 0, bytes.byteLength ?? bytes.length);
    const n = Math.floor(view.byteLength / 2);
    const out = new Float32Array(n);
    for (let i = 0; i < n; i++) out[i] = view.getInt16(i * 2, true) / 0x8000;
    return out;
  }

  function calcRms(x) {
    if (!x || x.length === 0) return 0;
    let acc = 0;
    for (let i = 0; i < x.length; i++) acc += x[i] * x[i];
    return Math.sqrt(acc / x.length);
  }

  class MicFramer {
    constructor({ inputRate, outputRate = MIC_RATE, frameMs = MIC_FRAME_MS } = {}) {
      if (!inputRate) throw new Error('MicFramer needs the capture rate');
      this.inputRate = inputRate;
      this.outputRate = outputRate;
      this.frameSamples = Math.round((outputRate * frameMs) / 1000);
      this.fir = inputRate > outputRate ? new LowPassFIR((0.45 * outputRate) / inputRate) : null;
      this.resampler = inputRate === outputRate ? null : new LinearResampler(inputRate, outputRate);
      this.tail = new Float32Array(0);
    }

    push(block) {
      let x = block;
      if (this.fir) x = this.fir.process(x);
      if (this.resampler) x = this.resampler.process(x);
      if (x.length === 0 && this.tail.length < this.frameSamples) return [];
      const merged = new Float32Array(this.tail.length + x.length);
      merged.set(this.tail, 0);
      merged.set(x, this.tail.length);
      const frames = [];
      let off = 0;
      while (merged.length - off >= this.frameSamples) {
        frames.push(floatToPCM16(merged.subarray(off, off + this.frameSamples)).buffer);
        off += this.frameSamples;
      }
      this.tail = merged.slice(off);
      return frames;
    }

    silentFrame() {
      return new Int16Array(this.frameSamples).buffer;
    }
  }

  const WORKLET_CODE = `
    class CaptureProcessor extends AudioWorkletProcessor {
      constructor(options) {
        super();
        this.blockSamples = options?.processorOptions?.blockSamples || 512;
        this.buf = new Float32Array(this.blockSamples);
        this.n = 0;
        this.startFrame = 0;
      }
      process(inputs) {
        const ch = inputs[0]?.[0];
        if (!ch) { this.n = 0; return true; }
        for (let i = 0; i < ch.length; i++) {
          if (this.n === 0) this.startFrame = currentFrame + i;
          this.buf[this.n++] = ch[i];
          if (this.n === this.blockSamples) {
            const samples = this.buf.slice();
            this.port.postMessage({ samples, startFrame: this.startFrame }, [samples.buffer]);
            this.n = 0;
          }
        }
        return true;
      }
    }
    registerProcessor('mic-capture', CaptureProcessor);
  `;

  let workletUrl = null;
  function getWorkletUrl() {
    if (!workletUrl) workletUrl = URL.createObjectURL(new Blob([WORKLET_CODE], { type: 'text/javascript' }));
    return workletUrl;
  }

  // 绝不做试音开关：iOS/Android 第二次 getUserMedia 会静音
  async function pickMic() {
    const base = { echoCancellation: true, noiseSuppression: true, autoGainControl: true, channelCount: 1 };
    let saved = '';
    try { saved = localStorage.getItem('moss_mic_id') || ''; } catch {}
    if (saved) {
      try { return await navigator.mediaDevices.getUserMedia({ audio: Object.assign({ deviceId: { exact: saved } }, base), video: false }); }
      catch { try { localStorage.removeItem('moss_mic_id'); } catch {} }
    }
    return navigator.mediaDevices.getUserMedia({ audio: base, video: false });
  }

  function createSessionAudio(opts = {}) {
    const leadSec = Number(opts.leadSeconds) > 0 ? Number(opts.leadSeconds) : DEFAULT_LEAD_SECONDS;
    const sendWs = () => (typeof opts.getWs === 'function' ? opts.getWs() : null);
    const isRunning = () => (typeof opts.isRunning === 'function' ? opts.isRunning() : false);

    let micStream = null;
    let actx = null;
    let pctx = null;
    let analyser = null;
    let spkGain = null;
    let lpFilter = null;
    let outGain = null;
    let micSource = null;
    let micNode = null;
    let micSink = null;
    let framer = null;
    let nextInputFrame = null;
    let spkTimer = null;

    let ctxQueue = [];
    let spkQueue = [];
    let spkLive = [];
    let spkNextStart = 0;
    const stoppedRuns = new Set();

    let mutedUntil = 0;
    let backSec = 0;
    // 🔴 自动录音（老大 2026-12-08 要求）：连接即录，录的是"实际播出来的声音"，
    // 走 MediaStreamDestination 从 outGain 取流，等价于耳朵听到的内容，不做任何额外加工。
    let recDest = null, recMedia = null, recChunks = [], recStartedAt = 0;
    let recMix = null, recMicSrc = null, recMicGain = null; // 录音混音链路（下行 + 麦克风）
    let gaps = 0;
    let micSent = 0;
    let framesRx = 0;
    let recvRaw = 0;
    let playedN = 0;
    let dropped = 0;
    let clipN = 0;
    let clipTotal = 0;
    let peakMax = 0;
    let vol = 0;

    function sendJson(obj) {
      const ws = sendWs();
      if (ws && ws.readyState === 1) {
        try { ws.send(JSON.stringify(obj)); } catch {}
      }
    }

    async function start() {
      micStream = await pickMic();
      actx = new AudioContext({ sampleRate: 48000 });
      if (actx.state === 'suspended') await actx.resume();
      await actx.audioWorklet.addModule(getWorkletUrl());

      framer = new MicFramer({ inputRate: actx.sampleRate });
      nextInputFrame = null;
      micSource = actx.createMediaStreamSource(micStream);
      micNode = new AudioWorkletNode(actx, 'mic-capture', {
        numberOfInputs: 1,
        numberOfOutputs: 1,
        channelCount: 1,
        processorOptions: { blockSamples: Math.round(actx.sampleRate * MIC_FRAME_MS / 1000) },
      });
      // 官方同款：Worklet 接到 gain=0 的 sink 再到 destination，防止浏览器节流/丢帧
      micSink = actx.createGain();
      micSink.gain.value = 0;
      micSource.connect(micNode);
      micNode.connect(micSink);
      micSink.connect(actx.destination);

      micNode.port.onmessage = ev => {
        const block = ev.data;
        if (!block || !block.samples) return;
        const samples = block.samples;
        if (Number.isSafeInteger(block.startFrame)) {
          if (nextInputFrame !== null && block.startFrame !== nextInputFrame) {
            framer = new MicFramer({ inputRate: actx.sampleRate });
          }
          nextInputFrame = block.startFrame + samples.length;
        }
        const level = calcRms(samples);
        vol = level;
        if (opts.onMicLevel) opts.onMicLevel(level);
        const ws = sendWs();
        const frames = framer.push(samples);
        for (const buf of frames) {
          if (isRunning() && ws && ws.readyState === 1) {
            const out = new Uint8Array(buf.byteLength + 1);
            out[0] = 0x00; // tagged-v1：0x00 = 16k PCM16 麦克风帧
            out.set(new Uint8Array(buf), 1);
            ws.send(out.buffer);
            micSent++;
          }
        }
      };

      pctx = new AudioContext({ sampleRate: SPEAKER_RATE });
      if (pctx.state === 'suspended') await pctx.resume();

      spkGain = pctx.createGain();
      spkGain.gain.value = 1.0;

      // 官方端 11-12kHz 窄带突发爆音（主语音 97.2% 在 0-8kHz）：10.5kHz 低通压掉边缘爆音，保留清亮人声
      lpFilter = pctx.createBiquadFilter();
      lpFilter.type = 'lowpass';
      lpFilter.frequency.value = 10500;
      lpFilter.Q.value = 0.707;

      analyser = pctx.createAnalyser();
      analyser.fftSize = 256;

      outGain = pctx.createGain();
      outGain.gain.value = 1.0;

      spkGain.connect(lpFilter);
      lpFilter.connect(analyser);
      analyser.connect(outGain);
      outGain.connect(pctx.destination);
      // 录音分支：把「AI 播出来的声音」和「你的麦克风」混成一路再录（不影响正常出声）
      // 🔴 只录下行会听不到用户自己说话，分不清是 AI 被切还是用户停顿（2026-12-08 实测踩坑）
      try {
        recDest = pctx.createMediaStreamDestination();
        // 🎧 分轨录制：左声道 = AI 实际播出来的声音，右声道 = 你的麦克风
        // 这样回放时能一眼看出"AI 被切"还是"用户没说话"，也是判断回声/抢话的直接证据。
        recMix = pctx.createChannelMerger(2);
        recMix.connect(recDest);
        outGain.connect(recMix, 0, 0);            // 左：下行（含 10.5k 滤波后的实际输出）
        if (micStream) {
          try {
            // 麦克风流来自另一个 AudioContext(actx)，跨 context 不能连节点；
            // 用 pctx 重新建一个 source（同一 MediaStream 可以多次被不同 context 引用）
            recMicSrc = pctx.createMediaStreamSource(micStream);
            recMicGain = pctx.createGain();
            recMicGain.gain.value = 0.9;
            recMicSrc.connect(recMicGain);
            recMicGain.connect(recMix, 0, 1);   // 右：上行（你说话）
          } catch (e) { if (opts.onLog) opts.onLog('麦克风接入录音失败: ' + e.message); }
        }
        recChunks = [];
        recMedia = new MediaRecorder(recDest.stream, { mimeType: MediaRecorder.isTypeSupported('audio/webm;codecs=opus') ? 'audio/webm;codecs=opus' : '' });
        recMedia.ondataavailable = e => { if (e.data && e.data.size) recChunks.push(e.data); };
        recStartedAt = Date.now();
        recMedia.start(2000); // 每 2 秒切一块，页面崩了也不至于全丢
        if (opts.onLog) opts.onLog('自动录音已开始');
      } catch (e) {
        if (opts.onLog) opts.onLog('录音初始化失败: ' + e.message);
        recMedia = null;
      }

      ctxQueue = [];
      spkQueue = [];
      spkLive = [];
      spkNextStart = 0;
      backSec = 0;
      gaps = 0;
      micSent = 0;
      framesRx = 0;
      recvRaw = 0;
      playedN = 0;
      dropped = 0;
      clipN = 0;
      clipTotal = 0;
      peakMax = 0;
      mutedUntil = 0;

      clearInterval(spkTimer);
      spkTimer = setInterval(tick, 10);
    }

    function onChunkMeta(m) {
      ctxQueue.push({
        cid: m.chunk_id || null,
        run: m.run_id || '',
        turn: m.turn_id || '',
      });
      if (ctxQueue.length > 512) ctxQueue.splice(0, ctxQueue.length - 512);
    }

    function onRunStarted(runId) {
      if (runId) stoppedRuns.delete(runId);
      mutedUntil = 0;
    }

    function markStoppedRun(runId) {
      if (!runId) return;
      stoppedRuns.add(runId);
      if (stoppedRuns.size > 200) {
        const first = stoppedRuns.values().next().value;
        stoppedRuns.delete(first);
      }
    }

    function onAudioFrame(ab) {
      recvRaw++;
      const ref = ctxQueue.length ? ctxQueue.shift() : { cid: null, run: '', turn: '' };
      if (!pctx || !spkGain) { dropped++; return; }

      try {
        const i16 = new Int16Array(ab);
        let c = 0, pk = 0;
        for (let i = 0; i < i16.length; i++) {
          const v = i16[i] < 0 ? -i16[i] : i16[i];
          if (v > pk) pk = v;
          if (v >= 32700) c++;
        }
        clipN += c;
        clipTotal += i16.length;
        if (pk > peakMax) peakMax = pk;
      } catch {}

      // 已打断的 run 在途晚到音频帧直接丢弃（消除打断尾音杂音）
      if ((ref.run && stoppedRuns.has(ref.run)) || Date.now() < mutedUntil) {
        if (ref.cid) sendJson({ action: 'client.flush', ids: [ref.cid] });
        return;
      }

      framesRx++;
      if (pctx.state === 'suspended') pctx.resume().catch(() => {});

      const pcmCopy = new Int16Array(ab);
      if (global.__pcmOn && Array.isArray(global.__pcmLog)) {
        global.__pcmLog.push({
          s: pcmCopy.slice(),
          cid: ref.cid,
          run: ref.run,
          turn: ref.turn,
          recvAt: pctx.currentTime,
          playAt: 0,
        });
      }
      spkQueue.push({ pcm: pcmCopy, cid: ref.cid, run: ref.run, turn: ref.turn });
      schedule();
    }

    // 🔴🔴 2026-12-09 播放端卡顿根因：原来每收到一块就立刻排程，从不蓄水。
    // 网络抖动 → 队列空 → 下一块只能"现在+160ms"起播，中间那段就是听感的"断一下"。
    // 实测 back 反复掉到 0.00（01:31-01:34 共 8 次），而音频本身连续。
    // 改成抖动缓冲：新一轮先攒够 PREBUF 才开播；同轮续播只要没断流就无缝接上。
    const PREBUF_SECONDS = 0.32;   // 新一轮起播前至少攒 320ms（实测抖动 80~170ms，留 2 倍余量）
    let started = false;           // 本轮是否已经开播
    function schedule() {
      if (!pctx || pctx.state !== 'running' || !spkGain) return;
      const now = pctx.currentTime;
      // 还没开播：攒够水再开
      if (!started) {
        let queued = 0;
        for (const q of spkQueue) queued += q.pcm.length / SPEAKER_RATE;
        queued += spkLive.length ? Math.max(0, spkLive[spkLive.length - 1].end - now) : 0;
        if (queued < PREBUF_SECONDS) return;   // 继续攒
        started = true;
        spkNextStart = now + leadSec;
      }
      if (spkNextStart < now + leadSec) {
        // 中途断水：队列已有新数据，就只补到 now+lead 接着排（不整段重排，避免"再等一整段"）；
        // 队列也空了才算这一轮结束，复位成"待蓄水"。
        if (spkLive.length === 0 && spkQueue.length === 0) { started = false; return; }
        if (spkLive.length > 0 || spkNextStart > 0) gaps++;
        spkNextStart = now + leadSec;
      }
      while (spkQueue.length) {
        if (spkNextStart - now > BACK_RESET_SECONDS) spkNextStart = now + leadSec;
        const c = spkQueue.shift();
        const f = pcm16ToFloat(c.pcm);
        if (!f.length) continue;
        const buf = pctx.createBuffer(1, f.length, SPEAKER_RATE);
        buf.getChannelData(0).set(f);
        const src = pctx.createBufferSource();
        src.buffer = buf;
        src.connect(spkGain);
        const start = spkNextStart;
        const end = start + f.length / SPEAKER_RATE;
        src.start(start);
        const rec = { src, start, end, cid: c.cid, run: c.run, turn: c.turn };
        if (global.__pcmOn && c.cid && Array.isArray(global.__pcmLog)) {
          for (let i = global.__pcmLog.length - 1; i >= 0; i--) {
            if (global.__pcmLog[i].cid === c.cid && !global.__pcmLog[i].playAt) {
              global.__pcmLog[i].playAt = start;
              break;
            }
          }
        }
        src.onended = () => {
          try { src.disconnect(); } catch {}
          tick();
        };
        spkLive.push(rec);
        spkNextStart = end;
      }
      tick();
    }

    function tick() {
      if (!pctx) return;
      const now = pctx.currentTime;
      const played = [];
      while (spkLive.length && spkLive[0].end <= now) {
        const rec = spkLive.shift();
        playedN++;
        try { rec.src.disconnect(); } catch {}
        if (rec.cid) played.push(rec.cid);
      }
      if (played.length) sendJson({ action: 'client.played', ids: played });
      backSec = spkLive.length ? Math.max(0, spkLive[spkLive.length - 1].end - now) : 0;
      if (!spkLive.length && !spkQueue.length) started = false;
    }

    function cancelPlayback(runId, muteMs = 0) {
      if (muteMs > 0) mutedUntil = Date.now() + muteMs;
      if (runId) markStoppedRun(runId);

      if (!runId) {
        const drop = [];
        for (const r of spkLive) {
          r.src.onended = null;
          try { r.src.stop(); r.src.disconnect(); } catch {}
          if (r.cid) drop.push(r.cid);
        }
        for (const q of spkQueue) { if (q.cid) drop.push(q.cid); }
        spkLive = [];
        spkQueue = [];
        ctxQueue = [];
        spkNextStart = 0;
        backSec = 0;
        if (drop.length) sendJson({ action: 'client.flush', ids: drop });
        return;
      }

      const now = pctx ? pctx.currentTime : 0;
      tick();
      const keep = [];
      const drop = [];
      for (const r of spkLive) {
        if (r.run !== runId) { keep.push(r); continue; }
        r.src.onended = null;
        try { r.src.stop(); r.src.disconnect(); } catch {}
        if (r.cid) drop.push(r.cid);
      }
      const qkeep = [];
      for (const q of spkQueue) {
        if (q.run === runId) { if (q.cid) drop.push(q.cid); }
        else qkeep.push(q);
      }
      spkLive = keep;
      spkQueue = qkeep;
      spkNextStart = keep.length ? Math.max(now, keep[keep.length - 1].end) : now;
      backSec = keep.length ? Math.max(0, keep[keep.length - 1].end - now) : 0;
      if (drop.length) sendJson({ action: 'client.flush', ids: drop });
    }

    function stop() {
      clearInterval(spkTimer);
      spkTimer = null;
      cancelPlayback(null);
      if (micNode) { try { micNode.port.onmessage = null; } catch {} }
      for (const n of [micSource, micNode, micSink, spkGain, lpFilter, analyser, outGain, recMix, recMicSrc, recMicGain]) {
        try { n && n.disconnect(); } catch {}
      }
      try { micStream && micStream.getTracks().forEach(t => t.stop()); } catch {}
      try { actx && actx.close(); } catch {}
      try { pctx && pctx.close(); } catch {}
      micStream = null; actx = null; pctx = null; analyser = null;
      spkGain = null; lpFilter = null; outGain = null;
      micSource = null; micNode = null; micSink = null;
      recMix = null; recMicSrc = null; recMicGain = null; recDest = null;
      framer = null; nextInputFrame = null;
    }

    // 把录到的音频 POST 给服务端（data/rec/ 下），失败只记日志不影响通话
    let uploading = false;
    async function uploadRecording(convo) {
      if (uploading) return null;
      if (!recMedia) return null;
      uploading = true;
      try {
        // 🔴 必须等 MediaRecorder 的 onstop：直接 stop() 后固定 sleep 350ms 会丢掉最后一段
        // （实测 16 秒会话只落盘 8.7 秒）。这里等真正的 onstop 事件，10 秒超时兜底。
        if (recMedia.state === 'recording') {
          await new Promise(r => {
            const done = () => { clearTimeout(t); r(); };
            const t = setTimeout(done, 10000);
            recMedia.addEventListener('stop', done, { once: true });
            try { recMedia.stop(); } catch { done(); }
          });
        }
        if (!recChunks.length) return null;
        const blob = new Blob(recChunks, { type: 'audio/webm' });
        const id = 'r' + Date.now().toString(36);
        const url = '/rec?convo=' + encodeURIComponent(convo || 'party') + '&id=' + id + '&ext=webm';
        const res = await fetch(url, { method: 'POST', body: blob, headers: { 'Content-Type': 'application/octet-stream' } });
        const j = await res.json().catch(() => null);
        if (opts.onLog) opts.onLog('录音已上传 ' + (j && j.file ? j.file : '?') + ' ' + Math.round(blob.size / 1024) + 'KB');
        recChunks = [];
        return j;
      } catch (e) {
        if (opts.onLog) opts.onLog('录音上传失败: ' + e.message);
        return null;
      } finally {
        uploading = false;
      }
    }

    return {
      start,
      stop,
      onChunkMeta,
      onRunStarted,
      onAudioFrame,
      cancelPlayback,
      // 结束录音并上传（幂等，可重复调用）
      async stopAndUploadRecording(convo) {
        return uploadRecording(convo);
      },
      get recording() { return { active: !!recMedia && recMedia.state === 'recording', chunks: recChunks.length, sinceMs: recStartedAt ? Date.now() - recStartedAt : 0 }; },
      resetIdleClock() {
        if (!spkLive.length && !spkQueue.length) { spkNextStart = 0; started = false; }
      },
      get analyser() { return analyser; },
      get pctx() { return pctx; },
      get micStream() { return micStream; },
      getMetrics() {
        return {
          backSec,
          gaps,
          micSent,
          framesRx,
          recvRaw,
          playedN,
          dropped,
          clipN,
          clipTotal,
          peakMax,
          vol,
          leadMs: Math.round(leadSec * 1000),
          liveLen: spkLive.length,
        };
      },
    };
  }

  global.MossAudio = {
    LowPassFIR,
    LinearResampler,
    MicFramer,
    createSessionAudio,
    pickMic,
    pcm16ToFloat,
    floatToPCM16,
  };
})(window);
