/* ============================================================================
   Procedural WebAudio Ambience & Combat SFX (Mute-by-Default, Zero Audio Files)
   ============================================================================ */
(function (global) {
  'use strict';

  class AmbientAudio {
    constructor() {
      this.ctx = null;
      this.master = null;
      this.muted = true;
      this.currentEnv = 'dungeon';
      this.ambienceNodes = [];
    }

    ensureContext() {
      if (this.ctx) return true;
      const AC = global.AudioContext || global.webkitAudioContext;
      if (!AC) return false;
      this.ctx = new AC();
      this.master = this.ctx.createGain();
      this.master.gain.value = 0;
      this.master.connect(this.ctx.destination);
      return true;
    }

    setMuted(muted) {
      this.muted = !!muted;
      if (!this.muted) {
        if (!this.ensureContext()) return;
        if (this.ctx.state === 'suspended') this.ctx.resume().catch(() => {});
        this.master.gain.setTargetAtTime(0.32, this.ctx.currentTime, 0.25);
        this.startEnvironment(this.currentEnv);
      } else if (this.ctx && this.master) {
        this.master.gain.setTargetAtTime(0.0, this.ctx.currentTime, 0.2);
      }
    }

    toggle() {
      this.setMuted(!this.muted);
      return !this.muted;
    }

    stopAmbience() {
      this.ambienceNodes.forEach(n => {
        try { if (n.stop) n.stop(); } catch (_) {}
        try { if (n.disconnect) n.disconnect(); } catch (_) {}
      });
      this.ambienceNodes = [];
    }

    createNoiseBuffer(seconds) {
      const len = this.ctx.sampleRate * seconds;
      const buf = this.ctx.createBuffer(1, len, this.ctx.sampleRate);
      const data = buf.getChannelData(0);
      let last = 0;
      for (let i = 0; i < len; i++) {
        const w = Math.random() * 2 - 1;
        last = (last + 0.04 * w) / 1.04;
        data[i] = last * 2.5;
      }
      return buf;
    }

    startEnvironment(env) {
      this.currentEnv = env || 'dungeon';
      if (this.muted || !this.ctx) return;
      this.stopAmbience();

      const presets = {
        forest:   { freq: 340, q: 1.4, drone: 98,  gain: 0.16 },
        swamp:    { freq: 210, q: 2.2, drone: 73,  gain: 0.22 },
        dungeon:  { freq: 140, q: 3.0, drone: 55,  gain: 0.24 },
        cave:     { freq: 120, q: 3.5, drone: 49,  gain: 0.25 },
        tavern:   { freq: 480, q: 0.9, drone: 110, gain: 0.14 },
        mountain: { freq: 520, q: 2.6, drone: 82,  gain: 0.20 },
        desert:   { freq: 420, q: 2.1, drone: 92,  gain: 0.18 },
        void:     { freq: 180, q: 4.5, drone: 41,  gain: 0.26 }
      };
      const p = presets[this.currentEnv] || presets.dungeon;

      const noise = this.ctx.createBufferSource();
      noise.buffer = this.createNoiseBuffer(4);
      noise.loop = true;

      const filter = this.ctx.createBiquadFilter();
      filter.type = 'bandpass';
      filter.frequency.value = p.freq;
      filter.Q.value = p.q;

      const nGain = this.ctx.createGain();
      nGain.gain.value = p.gain;

      noise.connect(filter);
      filter.connect(nGain);
      nGain.connect(this.master);
      noise.start();

      const osc = this.ctx.createOscillator();
      osc.type = 'sine';
      osc.frequency.value = p.drone;
      const oGain = this.ctx.createGain();
      oGain.gain.value = 0.08;
      osc.connect(oGain);
      oGain.connect(this.master);
      osc.start();

      this.ambienceNodes.push(noise, filter, nGain, osc, oGain);
    }

    playCue(kind) {
      if (this.muted || !this.ctx) return;
      const t = this.ctx.currentTime;
      const osc = this.ctx.createOscillator();
      const gain = this.ctx.createGain();
      osc.connect(gain);
      gain.connect(this.master);

      if (kind === 'attack' || kind === 'slam' || kind === 'hit') {
        osc.type = 'sawtooth';
        osc.frequency.setValueAtTime(160, t);
        osc.frequency.exponentialRampToValueAtTime(38, t + 0.22);
        gain.gain.setValueAtTime(0.35, t);
        gain.gain.exponentialRampToValueAtTime(0.001, t + 0.24);
        osc.start(t); osc.stop(t + 0.25);
      } else if (kind === 'breath' || kind === 'roar') {
        osc.type = 'sawtooth';
        osc.frequency.setValueAtTime(110, t);
        osc.frequency.exponentialRampToValueAtTime(45, t + 0.65);
        gain.gain.setValueAtTime(0.28, t);
        gain.gain.exponentialRampToValueAtTime(0.001, t + 0.7);
        osc.start(t); osc.stop(t + 0.72);
      } else if (kind === 'spell' || kind === 'ray') {
        osc.type = 'triangle';
        osc.frequency.setValueAtTime(520, t);
        osc.frequency.exponentialRampToValueAtTime(1040, t + 0.32);
        gain.gain.setValueAtTime(0.22, t);
        gain.gain.exponentialRampToValueAtTime(0.001, t + 0.36);
        osc.start(t); osc.stop(t + 0.38);
      } else if (kind === 'death') {
        osc.type = 'sine';
        osc.frequency.setValueAtTime(140, t);
        osc.frequency.exponentialRampToValueAtTime(28, t + 0.9);
        gain.gain.setValueAtTime(0.4, t);
        gain.gain.exponentialRampToValueAtTime(0.001, t + 0.95);
        osc.start(t); osc.stop(t + 0.96);
      } else if (kind === 'reveal' || kind === 'lair') {
        osc.type = 'triangle';
        osc.frequency.setValueAtTime(92, t);
        osc.frequency.exponentialRampToValueAtTime(185, t + 0.45);
        gain.gain.setValueAtTime(0.32, t);
        gain.gain.exponentialRampToValueAtTime(0.001, t + 0.55);
        osc.start(t); osc.stop(t + 0.58);
      }
    }
  }

  global.EBAudio = new AmbientAudio();
})(window);
