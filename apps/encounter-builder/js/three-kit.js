/* ============================================================================
   HIGH-CRAFT PROCEDURAL THREE.JS SCULPTING, TEXTURING & ANATOMY KIT (K)
   Pass 3 Systemic Builder Upgrade:
   - FIXED INVERTED NORMALS in buildTaperTube (correct outward Frenet winding
     (a, d, b, b, d, c) and outward tip cap) + non-indexed negative-det fix in
     mergeStaticRigMeshes. No appendage shades inside-out anywhere.
   - SHARED TOOTH HELPER (addToothRow): upper fangs point down & slightly back,
     lower fangs point up & slightly back, roots embedded cleanly in gumline.
   - SHARED SCULPTED BROW HELPER (addBrowRidge): curved 3D brow tubes hugging
     skull contour above eyes (replaces all flat plank boxes).
   - CURVE-ATTACHED SPINES (addSpinesAlongCurve + fixed makeChain spines):
     every dorsal/neck/tail spine embeds cleanly into the body/tail centerline.
   - CURVED TENTACLES (makeCurvedTentacle): sinuous S-curved tapered tentacles
     with suckers & tangent-aligned tips (Displacer Beast, Mind Flayer, etc.).
   - PER-SURFACE TEXTURE SCALE & BUMP CALIBRATION: large scales on backs,
     fine sleek scales on limbs/faces, smooth skin on faces/hands, cloth weave
     only on cloth, fur streaks on furry limbs — strictly shared/cached.
   - REBUILT DRAGON, ROBED HUMANOID, BEAKED, BELLY-GIANT & OOZE PROPORTIONS.
   ============================================================================ */
(function (global) {
  'use strict';

  const SIZE_TARGET_HEIGHT = {
    Tiny: 0.72,
    Small: 1.22,
    Medium: 1.92,
    Large: 2.95,
    Huge: 4.15,
    Gargantuan: 5.45
  };

  function createKit(THREE) {
    const geoCache = new Map();
    const texCache = new Map();

    function cachedGeo(key, factory) {
      let g = geoCache.get(key);
      if (!g) {
        g = factory();
        geoCache.set(key, g);
      }
      return g;
    }

    /* ========================================================================
       SHARED / CACHED PROCEDURAL CANVAS TEXTURE LIBRARY (PER-SURFACE SCALES)
       Every texture is generated ONCE per kit instance and shared across all
       407 monsters. Repeat density and bump strength are calibrated per surface
       so faces/limbs stay sleek while backs/cloth/stone/wood show rich grain.
       ======================================================================== */
    function seededRand(seed) {
      let s = seed >>> 0;
      return () => {
        s = (s * 1664525 + 1013904223) >>> 0;
        return s / 4294967296;
      };
    }

    function makeCanvasTex(size, drawFn, repeatX = 1, repeatY = 1) {
      const cv = document.createElement('canvas');
      cv.width = size;
      cv.height = size;
      const ctx = cv.getContext('2d');
      drawFn(ctx, size);
      const tex = new THREE.CanvasTexture(cv);
      tex.wrapS = THREE.RepeatWrapping;
      tex.wrapT = THREE.RepeatWrapping;
      // Keep shared texture repeat strictly square (1:1); normalizeIsometricUVs sets true world-scale & aspect per mesh!
      tex.repeat.set(1, 1);
      tex.needsUpdate = true;
      return tex;
    }

    function getSurfaceTextures(kind) {
      if (!kind || kind === 'none') return null;
      // Alias 'scales' -> 'scalesLarge' for backward compatibility
      const key = kind === 'scales' ? 'scalesLarge' : kind;
      if (texCache.has(key)) return texCache.get(key);

      const S = 256;
      const rng = seededRand(key.split('').reduce((a, c) => a * 31 + c.charCodeAt(0), 17));
      let pair;

      if (key === 'scalesLarge' || key === 'scalesFine') {
        const fine = key === 'scalesFine';
        const drawScales = (ctx, isBump) => {
          ctx.fillStyle = isBump ? (fine ? '#7a7a7a' : '#585858') : (fine ? '#d8d6d4' : '#c0beba');
          ctx.fillRect(0, 0, S, S);
          const rows = fine ? 14 : 8, cols = fine ? 12 : 6;
          const rw = S / cols, rh = S / rows;
          for (let r = -1; r <= rows; r++) {
            for (let c = -1; c <= cols; c++) {
              const cx = (c + (r % 2 ? 0.5 : 0)) * rw;
              const cy = r * rh;
              const v = Math.floor((rng() - 0.5) * (fine ? 10 : 16));
              const grad = ctx.createRadialGradient(cx, cy - rh * 0.12, 1, cx, cy, rw * 0.72);
              if (isBump) {
                grad.addColorStop(0, `rgb(${(fine ? 195 : 225) + v},${(fine ? 195 : 225) + v},${(fine ? 195 : 225) + v})`);
                grad.addColorStop(0.75, `rgb(${(fine ? 145 : 150) + v},${(fine ? 145 : 150) + v},${(fine ? 145 : 150) + v})`);
                grad.addColorStop(1, fine ? '#686868' : '#323232');
              } else {
                grad.addColorStop(0, `rgb(${248 + v},${246 + v},${244 + v})`);
                grad.addColorStop(0.78, `rgb(${(fine ? 228 : 212) + v},${(fine ? 226 : 210) + v},${(fine ? 224 : 208) + v})`);
                grad.addColorStop(1, fine ? '#b8b4b0' : '#8c8884');
              }
              ctx.fillStyle = grad;
              ctx.beginPath();
              ctx.moveTo(cx, cy - rh * 0.60);
              ctx.quadraticCurveTo(cx + rw * 0.56, cy, cx, cy + rh * 0.70);
              ctx.quadraticCurveTo(cx - rw * 0.56, cy, cx, cy - rh * 0.60);
              ctx.fill();
              ctx.strokeStyle = isBump
                ? (fine ? 'rgba(80,80,80,0.45)' : 'rgba(28,28,28,0.75)')
                : (fine ? 'rgba(85,80,78,0.18)' : 'rgba(42,38,36,0.34)');
              ctx.lineWidth = fine ? 0.9 : 1.6;
              ctx.stroke();
            }
          }
        };
        pair = {
          map: makeCanvasTex(S, c => drawScales(c, false), fine ? 2.6 : 1.6, fine ? 2.6 : 1.6),
          bump: makeCanvasTex(S, c => drawScales(c, true), fine ? 2.6 : 1.6, fine ? 2.6 : 1.6),
          bumpScale: fine ? 0.012 : 0.028
        };
      } else if (key === 'belly') {
        const drawBelly = (ctx, isBump) => {
          ctx.fillStyle = isBump ? '#828282' : '#e2ded8';
          ctx.fillRect(0, 0, S, S);
          const bands = 8;
          const bh = S / bands;
          for (let b = 0; b < bands; b++) {
            const y = b * bh;
            const g = ctx.createLinearGradient(0, y, 0, y + bh);
            g.addColorStop(0, isBump ? '#525252' : '#b8b2a8');
            g.addColorStop(0.22, isBump ? '#b4b4b4' : '#f2eee6');
            g.addColorStop(1, isBump ? '#888888' : '#dbd5cc');
            ctx.fillStyle = g;
            ctx.fillRect(0, y, S, bh);
          }
        };
        pair = {
          map: makeCanvasTex(S, c => drawBelly(c, false), 1.5, 2.0),
          bump: makeCanvasTex(S, c => drawBelly(c, true), 1.5, 2.0),
          bumpScale: 0.011
        };
      } else if (key === 'skinSmooth') {
        const drawSkin = (ctx, isBump) => {
          ctx.fillStyle = isBump ? '#808080' : '#ece8e4';
          ctx.fillRect(0, 0, S, S);
          for (let i = 0; i < 220; i++) {
            const x = rng() * S, y = rng() * S, r = 5 + rng() * 14;
            const hi = rng() > 0.5;
            ctx.fillStyle = isBump
              ? (hi ? 'rgba(155,155,155,0.16)' : 'rgba(105,105,105,0.16)')
              : (hi ? 'rgba(255,250,246,0.18)' : 'rgba(182,168,162,0.14)');
            ctx.beginPath(); ctx.arc(x, y, r, 0, Math.PI * 2); ctx.fill();
          }
        };
        pair = {
          map: makeCanvasTex(S, c => drawSkin(c, false), 1.8, 1.8),
          bump: makeCanvasTex(S, c => drawSkin(c, true), 1.8, 1.8),
          bumpScale: 0.007
        };
      } else if (key === 'fur') {
        const drawFur = (ctx, isBump) => {
          ctx.fillStyle = isBump ? '#7c7c7c' : '#d2cec8';
          ctx.fillRect(0, 0, S, S);
          for (let i = 0; i < 640; i++) {
            const x = rng() * S, y = rng() * S, len = 18 + rng() * 30;
            const dx = (rng() - 0.5) * 4;
            const light = rng() > 0.45;
            ctx.strokeStyle = isBump
              ? (light ? 'rgba(215,215,215,0.45)' : 'rgba(55,55,55,0.45)')
              : (light ? 'rgba(252,250,245,0.42)' : 'rgba(105,96,88,0.34)');
            ctx.lineWidth = 1.1 + rng() * 1.5;
            ctx.beginPath(); ctx.moveTo(x, y); ctx.quadraticCurveTo(x + dx * 0.5, y + len * 0.5, x + dx, y + len); ctx.stroke();
            if (y + len > S) {
              ctx.beginPath(); ctx.moveTo(x, y - S); ctx.quadraticCurveTo(x + dx * 0.5, y + len * 0.5 - S, x + dx, y + len - S); ctx.stroke();
            }
          }
        };
        pair = {
          map: makeCanvasTex(S, c => drawFur(c, false), 2.0, 2.2),
          bump: makeCanvasTex(S, c => drawFur(c, true), 2.0, 2.2),
          bumpScale: 0.022
        };
      } else if (key === 'feathers') {
        const drawFeathers = (ctx, isBump) => {
          ctx.fillStyle = isBump ? '#5a5a5a' : '#c6c2bc';
          ctx.fillRect(0, 0, S, S);
          const rows = 8, cols = 6;
          const rw = S / cols, rh = S / rows;
          for (let r = -1; r <= rows; r++) {
            for (let c = -1; c <= cols; c++) {
              const cx = (c + (r % 2 ? 0.5 : 0)) * rw;
              const cy = r * rh;
              const g = ctx.createLinearGradient(cx, cy - rh * 0.5, cx, cy + rh * 0.85);
              if (isBump) {
                g.addColorStop(0, '#c0c0c0'); g.addColorStop(0.8, '#888888'); g.addColorStop(1, '#3c3c3c');
              } else {
                g.addColorStop(0, '#f4f0ea'); g.addColorStop(0.78, '#d4d0c8'); g.addColorStop(1, '#9a948c');
              }
              ctx.fillStyle = g;
              ctx.beginPath(); ctx.ellipse(cx, cy + rh * 0.15, rw * 0.54, rh * 0.72, 0, 0, Math.PI * 2); ctx.fill();
              ctx.strokeStyle = isBump ? '#dcdcdc' : 'rgba(255,252,245,0.52)';
              ctx.lineWidth = 1.4;
              ctx.beginPath(); ctx.moveTo(cx, cy - rh * 0.42); ctx.lineTo(cx, cy + rh * 0.70); ctx.stroke();
            }
          }
        };
        pair = {
          map: makeCanvasTex(S, c => drawFeathers(c, false), 2.0, 2.0),
          bump: makeCanvasTex(S, c => drawFeathers(c, true), 2.0, 2.0),
          bumpScale: 0.024
        };
      } else if (key === 'stone') {
        const drawStone = (ctx, isBump) => {
          ctx.fillStyle = isBump ? '#808080' : '#d2d0cc';
          ctx.fillRect(0, 0, S, S);
          for (let i = 0; i < 380; i++) {
            const x = rng() * S, y = rng() * S, r = 3 + rng() * 15;
            const v = Math.floor(isBump ? (65 + rng() * 130) : (172 + rng() * 70));
            ctx.fillStyle = `rgba(${v},${v},${v},0.26)`;
            ctx.beginPath(); ctx.arc(x, y, r, 0, Math.PI * 2); ctx.fill();
          }
          ctx.strokeStyle = isBump ? 'rgba(26,26,26,0.70)' : 'rgba(65,60,58,0.40)';
          for (let c = 0; c < 16; c++) {
            let x = rng() * S, y = rng() * S;
            ctx.lineWidth = 0.8 + rng() * 1.3;
            ctx.beginPath(); ctx.moveTo(x, y);
            for (let s = 0; s < 5; s++) { x += (rng() - 0.5) * 34; y += (rng() - 0.5) * 34; ctx.lineTo(x, y); }
            ctx.stroke();
          }
        };
        pair = {
          map: makeCanvasTex(S, c => drawStone(c, false), 1.8, 1.8),
          bump: makeCanvasTex(S, c => drawStone(c, true), 1.8, 1.8),
          bumpScale: 0.036
        };
      } else if (key === 'wood') {
        const drawWood = (ctx, isBump) => {
          ctx.fillStyle = isBump ? '#808080' : '#d6cec4';
          ctx.fillRect(0, 0, S, S);
          for (let y = 0; y < S; y += 2) {
            const wave = Math.sin(y * 0.09) * 14 + Math.sin(y * 0.27) * 6;
            const v = Math.floor((isBump ? 128 : 206) + wave + (rng() - 0.5) * 16);
            ctx.fillStyle = `rgb(${v},${v},${v})`;
            ctx.fillRect(0, y, S, 2);
          }
          for (let p = 0; p < 4; p++) {
            ctx.fillStyle = isBump ? '#242424' : 'rgba(42,30,20,0.44)';
            ctx.fillRect(0, p * (S / 4), S, 3);
          }
          for (let k = 0; k < 5; k++) {
            ctx.strokeStyle = isBump ? 'rgba(42,42,42,0.5)' : 'rgba(70,50,34,0.32)';
            ctx.lineWidth = 1.5;
            ctx.beginPath(); ctx.ellipse(rng() * S, rng() * S, 14, 5, 0, 0, Math.PI * 2); ctx.stroke();
          }
        };
        pair = {
          map: makeCanvasTex(S, c => drawWood(c, false), 2.0, 2.0),
          bump: makeCanvasTex(S, c => drawWood(c, true), 2.0, 2.0),
          bumpScale: 0.032
        };
      } else if (key === 'cloth') {
        const drawCloth = (ctx, isBump) => {
          ctx.fillStyle = isBump ? '#808080' : '#e0dcd6';
          ctx.fillRect(0, 0, S, S);
          for (let i = 0; i < S; i += 4) {
            ctx.fillStyle = isBump ? 'rgba(205,205,205,0.24)' : 'rgba(255,252,248,0.18)';
            ctx.fillRect(i, 0, 2, S);
            ctx.fillStyle = isBump ? 'rgba(55,55,55,0.22)' : 'rgba(82,76,72,0.14)';
            ctx.fillRect(0, i, S, 2);
          }
          for (let f = 0; f < 6; f++) {
            const fx = (f / 6) * S;
            const g = ctx.createLinearGradient(fx, 0, fx + S / 6, 0);
            g.addColorStop(0, isBump ? 'rgba(40,40,40,0.26)' : 'rgba(65,60,60,0.18)');
            g.addColorStop(0.5, isBump ? 'rgba(220,220,220,0.20)' : 'rgba(255,255,255,0.14)');
            g.addColorStop(1, isBump ? 'rgba(40,40,40,0.26)' : 'rgba(65,60,60,0.18)');
            ctx.fillStyle = g;
            ctx.fillRect(fx, 0, S / 6, S);
          }
        };
        pair = {
          map: makeCanvasTex(S, c => drawCloth(c, false), 2.4, 2.4),
          bump: makeCanvasTex(S, c => drawCloth(c, true), 2.4, 2.4),
          bumpScale: 0.015
        };
      } else if (key === 'bone') {
        const drawBone = (ctx, isBump) => {
          ctx.fillStyle = isBump ? '#8c8c8c' : '#e8e2d6';
          ctx.fillRect(0, 0, S, S);
          for (let i = 0; i < 200; i++) {
            ctx.fillStyle = isBump ? 'rgba(50,50,50,0.28)' : 'rgba(120,108,90,0.20)';
            ctx.fillRect(rng() * S, rng() * S, 1.4, 10 + rng() * 22);
          }
          for (let i = 0; i < 110; i++) {
            ctx.fillStyle = isBump ? 'rgba(35,35,35,0.34)' : 'rgba(105,92,76,0.20)';
            ctx.beginPath(); ctx.arc(rng() * S, rng() * S, 1 + rng() * 2.2, 0, Math.PI * 2); ctx.fill();
          }
        };
        pair = {
          map: makeCanvasTex(S, c => drawBone(c, false), 1.8, 1.8),
          bump: makeCanvasTex(S, c => drawBone(c, true), 1.8, 1.8),
          bumpScale: 0.020
        };
      } else if (key === 'metal') {
        const drawMetal = (ctx, isBump) => {
          ctx.fillStyle = isBump ? '#868686' : '#e6e8ec';
          ctx.fillRect(0, 0, S, S);
          for (let i = 0; i < 320; i++) {
            const y = rng() * S;
            ctx.fillStyle = rng() > 0.5
              ? (isBump ? 'rgba(215,215,215,0.20)' : 'rgba(255,255,255,0.20)')
              : (isBump ? 'rgba(52,52,52,0.18)' : 'rgba(120,125,135,0.15)');
            ctx.fillRect(0, y, S, 1 + rng() * 1.4);
          }
          ctx.strokeStyle = isBump ? 'rgba(35,35,35,0.42)' : 'rgba(255,255,255,0.38)';
          for (let s = 0; s < 22; s++) {
            const x = rng() * S, y = rng() * S, ang = rng() * Math.PI;
            const len = 12 + rng() * 32;
            ctx.lineWidth = 0.85;
            ctx.beginPath(); ctx.moveTo(x, y); ctx.lineTo(x + Math.cos(ang) * len, y + Math.sin(ang) * len); ctx.stroke();
          }
        };
        pair = {
          map: makeCanvasTex(S, c => drawMetal(c, false), 2.0, 2.0),
          bump: makeCanvasTex(S, c => drawMetal(c, true), 2.0, 2.0),
          bumpScale: 0.016
        };
      } else if (key === 'chitin') {
        const drawChitin = (ctx, isBump) => {
          ctx.fillStyle = isBump ? '#7a7a7a' : '#dcdbe0';
          ctx.fillRect(0, 0, S, S);
          for (let b = 0; b < 6; b++) {
            const y = b * (S / 6);
            const g = ctx.createLinearGradient(0, y, 0, y + S / 6);
            g.addColorStop(0, isBump ? '#3a3a3a' : '#96949c');
            g.addColorStop(0.25, isBump ? '#d4d4d4' : '#f2f0f6');
            g.addColorStop(1, isBump ? '#747474' : '#c6c4ce');
            ctx.fillStyle = g;
            ctx.fillRect(0, y, S, S / 6);
          }
        };
        pair = {
          map: makeCanvasTex(S, c => drawChitin(c, false), 2.0, 2.0),
          bump: makeCanvasTex(S, c => drawChitin(c, true), 2.0, 2.0),
          bumpScale: 0.022
        };
      } else if (key === 'membrane') {
        const drawMem = (ctx, isBump) => {
          ctx.fillStyle = isBump ? '#707070' : '#dcd4d0';
          ctx.fillRect(0, 0, S, S);
          for (let v = 0; v < 22; v++) {
            let x = rng() * S, y = rng() * S;
            ctx.strokeStyle = isBump ? 'rgba(215,215,215,0.52)' : 'rgba(105,68,68,0.30)';
            ctx.lineWidth = 1.3 + rng() * 1.6;
            ctx.beginPath(); ctx.moveTo(x, y);
            for (let s = 0; s < 6; s++) { x += (rng() - 0.35) * 28; y += (rng() - 0.5) * 26; ctx.lineTo(x, y); }
            ctx.stroke();
          }
        };
        pair = {
          map: makeCanvasTex(S, c => drawMem(c, false), 1.4, 1.4),
          bump: makeCanvasTex(S, c => drawMem(c, true), 1.4, 1.4),
          bumpScale: 0.022
        };
      } else if (key === 'skinUndead') {
        // Desiccated gaunt corpse parchment with sunken wrinkles & mottled decay (Wight, Zombie, Ghoul, Revenant)
        const drawUndead = (ctx, isBump) => {
          ctx.fillStyle = isBump ? '#7c7c7c' : '#d2d0c8';
          ctx.fillRect(0, 0, S, S);
          for (let i = 0; i < 240; i++) {
            const x = rng() * S, y = rng() * S, r = 2 + rng() * 10;
            const hi = rng() > 0.52;
            ctx.fillStyle = isBump
              ? (hi ? 'rgba(185,185,185,0.22)' : 'rgba(55,55,55,0.26)')
              : (hi ? 'rgba(230,228,218,0.20)' : 'rgba(84,88,78,0.24)');
            ctx.beginPath(); ctx.arc(x, y, r, 0, Math.PI * 2); ctx.fill();
          }
          ctx.strokeStyle = isBump ? 'rgba(34,34,34,0.48)' : 'rgba(66,64,58,0.34)';
          for (let c = 0; c < 26; c++) {
            let x = rng() * S, y = rng() * S;
            ctx.lineWidth = 0.9 + rng() * 1.1;
            ctx.beginPath(); ctx.moveTo(x, y);
            for (let s = 0; s < 4; s++) { x += (rng() - 0.5) * 28; y += (rng() - 0.35) * 26; ctx.lineTo(x, y); }
            ctx.stroke();
          }
        };
        pair = {
          map: makeCanvasTex(S, c => drawUndead(c, false), 1.6, 1.6),
          bump: makeCanvasTex(S, c => drawUndead(c, true), 1.6, 1.6),
          bumpScale: 0.022
        };
      } else if (key === 'skinWrapped') {
        // Overlapping weathered linen burial bandages & frayed seams (Mummy, Mummy Lord)
        const drawWrap = (ctx, isBump) => {
          ctx.fillStyle = isBump ? '#787878' : '#dcd2bc';
          ctx.fillRect(0, 0, S, S);
          const strips = 8;
          const sh = S / strips;
          for (let r = 0; r < strips; r++) {
            const y = r * sh;
            const v = Math.floor((rng() - 0.5) * 26);
            ctx.fillStyle = isBump ? `rgb(${150 + v},${150 + v},${150 + v})` : `rgb(${216 + v},${206 + v},${184 + v})`;
            ctx.fillRect(0, y + 2, S, sh - 4);
            ctx.fillStyle = isBump ? '#282828' : 'rgba(72,58,40,0.48)';
            ctx.fillRect(0, y, S, 2.5);
            for (let t = 0; t < S; t += 5) {
              ctx.fillStyle = isBump ? 'rgba(110,110,110,0.22)' : 'rgba(115,98,74,0.16)';
              ctx.fillRect(t, y + 2, 1.5, sh - 4);
            }
          }
          // Diagonal overlapping wrap seam
          ctx.strokeStyle = isBump ? 'rgba(30,30,30,0.65)' : 'rgba(78,62,42,0.42)';
          ctx.lineWidth = 3;
          ctx.beginPath(); ctx.moveTo(0, S * 0.25); ctx.lineTo(S, S * 0.65); ctx.stroke();
          ctx.beginPath(); ctx.moveTo(0, S * 0.72); ctx.lineTo(S, S * 0.18); ctx.stroke();
        };
        pair = {
          map: makeCanvasTex(S, c => drawWrap(c, false), 1.8, 1.8),
          bump: makeCanvasTex(S, c => drawWrap(c, true), 1.8, 1.8),
          bumpScale: 0.028
        };
      } else if (key === 'skinWarty') {
        // Rugged blotchy warty hide with scars & pores (Ogre, Troll, Goblin, Bugbear, Hill Giant)
        const drawWarty = (ctx, isBump) => {
          ctx.fillStyle = isBump ? '#7e7e7e' : '#d6cfc4';
          ctx.fillRect(0, 0, S, S);
          for (let i = 0; i < 220; i++) {
            const x = rng() * S, y = rng() * S, r = 2.5 + rng() * 9;
            const hi = rng() > 0.42;
            ctx.fillStyle = isBump
              ? (hi ? 'rgba(205,205,205,0.28)' : 'rgba(54,54,54,0.24)')
              : (hi ? 'rgba(238,232,220,0.22)' : 'rgba(104,90,74,0.22)');
            ctx.beginPath(); ctx.arc(x, y, r, 0, Math.PI * 2); ctx.fill();
          }
          // Subtle raised warts & battle scar creases
          for (let w = 0; w < 24; w++) {
            const x = rng() * S, y = rng() * S, r = 2 + rng() * 3.5;
            ctx.fillStyle = isBump ? 'rgba(235,235,235,0.52)' : 'rgba(110,94,76,0.34)';
            ctx.beginPath(); ctx.arc(x, y, r, 0, Math.PI * 2); ctx.fill();
          }
          ctx.strokeStyle = isBump ? 'rgba(42,42,42,0.45)' : 'rgba(96,74,64,0.28)';
          for (let s = 0; s < 10; s++) {
            const x = rng() * S, y = rng() * S, a = rng() * Math.PI;
            ctx.lineWidth = 1.4;
            ctx.beginPath(); ctx.moveTo(x, y); ctx.lineTo(x + Math.cos(a) * 26, y + Math.sin(a) * 26); ctx.stroke();
          }
        };
        pair = {
          map: makeCanvasTex(S, c => drawWarty(c, false), 1.6, 1.6),
          bump: makeCanvasTex(S, c => drawWarty(c, true), 1.6, 1.6),
          bumpScale: 0.022
        };
      } else if (key === 'skinGiant') {
        // Weathered rugged skin with subtle brow/cheek creases & pores (Giants, Dwarves, Genies)
        const drawGiant = (ctx, isBump) => {
          ctx.fillStyle = isBump ? '#808080' : '#dad4cc';
          ctx.fillRect(0, 0, S, S);
          for (let i = 0; i < 200; i++) {
            const x = rng() * S, y = rng() * S, r = 3 + rng() * 11;
            const hi = rng() > 0.5;
            ctx.fillStyle = isBump
              ? (hi ? 'rgba(182,182,182,0.18)' : 'rgba(68,68,68,0.18)')
              : (hi ? 'rgba(246,242,236,0.16)' : 'rgba(118,104,94,0.16)');
            ctx.beginPath(); ctx.arc(x, y, r, 0, Math.PI * 2); ctx.fill();
          }
          ctx.strokeStyle = isBump ? 'rgba(46,46,46,0.38)' : 'rgba(98,84,74,0.24)';
          for (let c = 0; c < 18; c++) {
            const x = rng() * S, y = rng() * S;
            ctx.lineWidth = 1.1;
            ctx.beginPath(); ctx.moveTo(x, y); ctx.lineTo(x + 22 + rng() * 18, y + (rng() - 0.5) * 8); ctx.stroke();
          }
        };
        pair = {
          map: makeCanvasTex(S, c => drawGiant(c, false), 1.6, 1.6),
          bump: makeCanvasTex(S, c => drawGiant(c, true), 1.6, 1.6),
          bumpScale: 0.018
        };
      } else if (key === 'skinFiend') {
        // Taut infernal/abyssal hide with sharp directional veins & subtle scar ridges (Marilith, Succubus, Balor, Devils)
        const drawFiend = (ctx, isBump) => {
          ctx.fillStyle = isBump ? '#808080' : '#dad2d0';
          ctx.fillRect(0, 0, S, S);
          for (let i = 0; i < 180; i++) {
            const x = rng() * S, y = rng() * S, r = 2 + rng() * 8;
            ctx.fillStyle = isBump ? 'rgba(165,165,165,0.16)' : 'rgba(102,72,76,0.14)';
            ctx.beginPath(); ctx.arc(x, y, r, 0, Math.PI * 2); ctx.fill();
          }
          for (let v = 0; v < 14; v++) {
            let x = rng() * S, y = rng() * S;
            ctx.strokeStyle = isBump ? 'rgba(206,206,206,0.36)' : 'rgba(96,52,58,0.24)';
            ctx.lineWidth = 1.1;
            ctx.beginPath(); ctx.moveTo(x, y);
            for (let s = 0; s < 4; s++) { x += (rng() - 0.5) * 30; y += (rng() - 0.4) * 28; ctx.lineTo(x, y); }
            ctx.stroke();
          }
        };
        pair = {
          map: makeCanvasTex(S, c => drawFiend(c, false), 1.6, 1.6),
          bump: makeCanvasTex(S, c => drawFiend(c, true), 1.6, 1.6),
          bumpScale: 0.017
        };
      } else {
        // 'hide' — veined organic monster flesh (Beholder, Aberrations, Trolls, Fiends)
        const drawHide = (ctx, isBump) => {
          ctx.fillStyle = isBump ? '#7e7e7e' : '#dad4ce';
          ctx.fillRect(0, 0, S, S);
          for (let i = 0; i < 300; i++) {
            const x = rng() * S, y = rng() * S, r = 3 + rng() * 11;
            const hi = rng() > 0.45;
            ctx.fillStyle = isBump
              ? (hi ? 'rgba(195,195,195,0.24)' : 'rgba(55,55,55,0.24)')
              : (hi ? 'rgba(250,245,240,0.22)' : 'rgba(115,96,90,0.20)');
            ctx.beginPath(); ctx.arc(x, y, r, 0, Math.PI * 2); ctx.fill();
          }
          for (let v = 0; v < 18; v++) {
            let x = rng() * S, y = rng() * S;
            ctx.strokeStyle = isBump ? 'rgba(220,220,220,0.42)' : 'rgba(92,58,62,0.28)';
            ctx.lineWidth = 1.2 + rng() * 1.4;
            ctx.beginPath(); ctx.moveTo(x, y);
            for (let s = 0; s < 5; s++) { x += (rng() - 0.5) * 34; y += (rng() - 0.5) * 34; ctx.lineTo(x, y); }
            ctx.stroke();
          }
        };
        pair = {
          map: makeCanvasTex(S, c => drawHide(c, false), 1.8, 1.8),
          bump: makeCanvasTex(S, c => drawHide(c, true), 1.8, 1.8),
          bumpScale: 0.024
        };
      }

      texCache.set(key, pair);
      return pair;
    }

    function getTextureStats() {
      return {
        surfaceTypes: texCache.size,
        totalTextures: texCache.size * 2,
        cachedGeometries: geoCache.size
      };
    }

    /* ---- Vertex-Color Gradient Painting ---- */
    function paintVerts(geo, opts = {}) {
      const g = opts.inPlace ? geo : geo.clone();
      const pos = g.attributes.position;
      if (!pos) return g;
      g.computeBoundingBox();
      const bb = g.boundingBox;
      const minY = bb.min.y, spanY = Math.max(0.001, bb.max.y - bb.min.y);
      const minZ = bb.min.z, spanZ = Math.max(0.001, bb.max.z - bb.min.z);

      const cTop = new THREE.Color(opts.top !== undefined ? opts.top : 0xffffff);
      const cBot = new THREE.Color(opts.bot !== undefined ? opts.bot : 0x9c9694);
      const cFront = opts.front !== undefined ? new THREE.Color(opts.front) : null;
      const tmp = new THREE.Color();
      const arr = new Float32Array(pos.count * 3);

      for (let i = 0; i < pos.count; i++) {
        const y = pos.getY(i), z = pos.getZ(i);
        const ty = Math.max(0, Math.min(1, (y - minY) / spanY));
        tmp.copy(cBot).lerp(cTop, ty);
        if (cFront) {
          const tz = Math.max(0, Math.min(1, (z - minZ) / spanZ));
          tmp.lerp(cFront, tz * (opts.frontWeight || 0.4));
        }
        arr[i * 3] = tmp.r; arr[i * 3 + 1] = tmp.g; arr[i * 3 + 2] = tmp.b;
      }
      g.setAttribute('color', new THREE.BufferAttribute(arr, 3));
      return g;
    }

    /* ========================================================================
       SCULPTED TAPERED ORGANIC TUBE (FIXED OUTWARD WINDING & NORMALS!)
       Frenet frame (T, N, B) satisfies T x N = B => B x T = +N (OUTWARD!).
       Winding (a, d, b, b, d, c) produces (d - a) x (b - a) = B x T = +N!
       ======================================================================== */
    function buildTaperTube(points, rStart, rEnd, radialSegs = 7, tubularSegs = 9, opts = {}) {
      const rSegs = Math.max(5, Math.min(radialSegs, 10));
      const tSegs = Math.max(4, Math.min(tubularSegs, 14));
      const vecs = points.map(p => (p.isVector3 ? p : new THREE.Vector3(p[0], p[1], p[2])));
      const curve = new THREE.CatmullRomCurve3(vecs);
      const frames = curve.computeFrenetFrames(tSegs, false);

      const positions = [];
      const uvs = [];
      const indices = [];

      for (let i = 0; i <= tSegs; i++) {
        const u = i / tSegs;
        const P = curve.getPointAt(u);
        const N = frames.normals[i];
        const B = frames.binormals[i];
        let r = rStart + (rEnd - rStart) * Math.pow(u, opts.taperPow || 1.0);
        if (opts.bulge) r *= 1 + Math.sin(u * Math.PI) * opts.bulge;
        if (opts.rings) r *= 1 + Math.sin(u * Math.PI * opts.rings * 2) * (opts.ringAmp || 0.08);

        for (let j = 0; j <= rSegs; j++) {
          const v = (j / rSegs) * Math.PI * 2;
          const cos = Math.cos(v);
          const sin = Math.sin(v);
          let rr = r;
          if (opts.flute) rr *= 1 + Math.cos(v * opts.flute) * 0.08;
          const sy = opts.squashY || 1;
          positions.push(
            P.x + rr * (cos * N.x + sin * B.x * sy),
            P.y + rr * (cos * N.y + sin * B.y * sy),
            P.z + rr * (cos * N.z + sin * B.z * sy)
          );
          uvs.push(u * 2, j / rSegs);
        }
      }

      const stride = rSegs + 1;
      for (let i = 0; i < tSegs; i++) {
        for (let j = 0; j < rSegs; j++) {
          const a = i * stride + j;
          const b = (i + 1) * stride + j;
          const c = (i + 1) * stride + (j + 1);
          const d = i * stride + (j + 1);
          // Outward CCW winding: (d - a) x (b - a) = B x T = +N!
          indices.push(a, d, b, b, d, c);
        }
      }

      // Outward-wound tip cap
      if (rEnd > 0.003) {
        const tipCenterIdx = positions.length / 3;
        const pEnd = curve.getPointAt(1);
        const tan = curve.getTangentAt(1);
        positions.push(pEnd.x + tan.x * rEnd * 0.42, pEnd.y + tan.y * rEnd * 0.42, pEnd.z + tan.z * rEnd * 0.42);
        uvs.push(2, 0.5);
        const lastRingStart = tSegs * stride;
        for (let j = 0; j < rSegs; j++) {
          indices.push(lastRingStart + j, lastRingStart + j + 1, tipCenterIdx);
        }
      }

      const geo = new THREE.BufferGeometry();
      geo.setAttribute('position', new THREE.Float32BufferAttribute(positions, 3));
      geo.setAttribute('uv', new THREE.Float32BufferAttribute(uvs, 2));
      geo.setIndex(indices);
      geo.computeVertexNormals();
      return geo;
    }

    /* ---- Sculpted Contoured Lathe Geometry ---- */
    function buildLathe(pairs, segs = 11, opts = {}) {
      const s = Math.max(6, Math.min(segs, 14));
      const pts = pairs.map(([r, y]) => new THREE.Vector2(Math.max(0.001, r), y));
      const geo = new THREE.LatheGeometry(pts, s);
      if (opts.pleats || opts.squashZ || opts.bendZ || opts.keel) {
        const pos = geo.attributes.position;
        for (let i = 0; i < pos.count; i++) {
          let x = pos.getX(i), y = pos.getY(i), z = pos.getZ(i);
          if (opts.pleats) {
            const ang = Math.atan2(z, x);
            const mul = 1 + Math.sin(ang * opts.pleats) * (opts.pleatAmp || 0.08);
            x *= mul; z *= mul;
          }
          if (opts.keel && z > 0) {
            const k = Math.max(0, 1 - Math.abs(x) * 1.45);
            z += k * opts.keel;
          }
          if (opts.squashZ) z *= opts.squashZ;
          if (opts.bendZ) z += Math.sin(y * Math.PI) * opts.bendZ;
          pos.setXYZ(i, x, y, z);
        }
        geo.computeVertexNormals();
      }
      return geo;
    }

    /* ---- Organic Vertex-Sculpted Sphere ---- */
    function buildSculptedSphere(r = 0.5, ws = 11, hs = 8, mode = 'organic', amp = 0.12) {
      const geo = new THREE.SphereGeometry(r, Math.min(ws, 13), Math.min(hs, 10));
      const pos = geo.attributes.position;
      for (let i = 0; i < pos.count; i++) {
        let x = pos.getX(i), y = pos.getY(i), z = pos.getZ(i);
        const nx = x / r, ny = y / r, nz = z / r;
        let d = 1;
        if (mode === 'brain') {
          d = 1 + (Math.sin(nx * 10 + ny * 7) * Math.cos(nz * 10 - ny * 5)) * amp;
        } else if (mode === 'craggy') {
          d = 1 + (Math.sin(nx * 5.2 + nz * 4.1) * Math.cos(ny * 6.3) + Math.sin(nz * 8.7) * 0.4) * amp;
        } else if (mode === 'shell') {
          const ridge = Math.abs(Math.sin(Math.atan2(x, z) * 6)) * amp;
          d = 1 + ridge * (ny > 0 ? 1 : 0.2);
        } else if (mode === 'foliage') {
          d = 1 + (Math.sin(nx * 7 + ny * 6) * Math.sin(nz * 7) + Math.cos(ny * 9) * 0.35) * amp;
        } else {
          d = 1 + Math.sin(nx * 5 + ny * 4 + nz * 6) * amp;
        }
        pos.setXYZ(i, x * d, y * d, z * d);
      }
      geo.computeVertexNormals();
      return geo;
    }

    /* ---- Lean Beveled Extruded 2D Shape ---- */
    function buildExtrude(pts2D, depth = 0.04, bevel = 0.012) {
      const shape = new THREE.Shape();
      pts2D.forEach(([x, y], idx) => {
        if (idx === 0) shape.moveTo(x, y);
        else shape.lineTo(x, y);
      });
      shape.closePath();
      const geo = new THREE.ExtrudeGeometry(shape, {
        depth,
        bevelEnabled: bevel > 0,
        bevelThickness: bevel,
        bevelSize: bevel,
        bevelSegments: 1,
        curveSegments: 3
      });
      geo.translate(0, 0, -depth * 0.5);
      geo.computeVertexNormals();
      return geo;
    }

    /* ---- Custom Scalloped Webbed Membrane ---- */
    function buildWebMembrane(origin, tipA, tipB, sag = 0.22) {
      const o = new THREE.Vector3(...origin);
      const a = new THREE.Vector3(...tipA);
      const b = new THREE.Vector3(...tipB);
      const mid = a.clone().lerp(b, 0.5);
      const scallop = mid.clone().lerp(o, sag);
      const segs = 5;
      const positions = [o.x, o.y, o.z];
      const uvs = [0, 0];
      const indices = [];
      for (let i = 0; i <= segs; i++) {
        const t = i / segs;
        const omt = 1 - t;
        positions.push(
          omt * omt * a.x + 2 * omt * t * scallop.x + t * t * b.x,
          omt * omt * a.y + 2 * omt * t * scallop.y + t * t * b.y,
          omt * omt * a.z + 2 * omt * t * scallop.z + t * t * b.z
        );
        uvs.push(1, t);
        if (i > 0) indices.push(0, i, i + 1);
      }
      const geo = new THREE.BufferGeometry();
      geo.setAttribute('position', new THREE.Float32BufferAttribute(positions, 3));
      geo.setAttribute('uv', new THREE.Float32BufferAttribute(uvs, 2));
      geo.setIndex(indices);
      geo.computeVertexNormals();
      return geo;
    }

    /* ---- Sculpted Curved Cape / Cloak Mesh ---- */
    function buildCurvedCape(width, height) {
      const geo = new THREE.PlaneGeometry(width, height, 6, 6);
      const pos = geo.attributes.position;
      for (let i = 0; i < pos.count; i++) {
        const x = pos.getX(i), y = pos.getY(i);
        const yn = (height * 0.5 - y) / height;
        const flare = 0.72 + yn * 0.58;
        const nx = x * flare;
        const ripple = Math.sin((x / (width * 0.5)) * Math.PI * 2.5) * 0.07 * yn;
        const curveBack = -Math.pow(yn, 1.35) * 0.34 - (x * x) * 0.14;
        pos.setXYZ(i, nx, y, curveBack + ripple);
      }
      geo.computeVertexNormals();
      return geo;
    }

    /* ---- Lean Sculpted Diamond Feather / Dorsal Spine Blade (Outward Normals, 28 tris) ---- */
    function buildLeanBlade() {
      const pos = [
        0, 0, 0,
        0.10, 0.36, 0.025,
        0, 0.36, 0.045,
        -0.10, 0.36, 0.025,
        0.07, 0.78, 0.012,
        -0.07, 0.78, 0.012,
        0, 1.0, 0,
        0, 0.36, -0.045
      ];
      const uvs = [0.5, 0, 1, 0.36, 0.5, 0.36, 0, 0.36, 0.85, 0.78, 0.15, 0.78, 0.5, 1, 0.5, 0.36];
      const idx = [
        0, 1, 2, 0, 2, 3,
        2, 1, 4, 2, 4, 6,
        2, 6, 5, 2, 5, 3,
        0, 7, 1, 0, 3, 7,
        7, 4, 1, 7, 6, 4,
        7, 5, 6, 7, 3, 5
      ];
      const geo = new THREE.BufferGeometry();
      geo.setAttribute('position', new THREE.Float32BufferAttribute(pos, 3));
      geo.setAttribute('uv', new THREE.Float32BufferAttribute(uvs, 2));
      geo.setIndex(idx);
      geo.computeVertexNormals();
      return geo;
    }

    /* ---- Shared Cached Geometries ---- */
    const G = {
      sphere: (r = 0.5, ws = 9, hs = 7) => {
        const w = Math.max(5, Math.min(ws, 11));
        const h = Math.max(4, Math.min(hs, 8));
        return cachedGeo(`sp_${r}_${w}_${h}`, () => new THREE.SphereGeometry(r, w, h));
      },
      box: (w = 1, h = 1, d = 1) => cachedGeo(`bx_${w}_${h}_${d}`, () => new THREE.BoxGeometry(w, h, d)),
      cyl: (rt = 0.5, rb = 0.5, h = 1, s = 7, hs = 1, open = false, ts = 0, tl = Math.PI * 2) => {
        const seg = Math.max(4, Math.min(s, 10));
        return cachedGeo(`cy_${rt}_${rb}_${h}_${seg}_${open}_${ts.toFixed(2)}_${tl.toFixed(2)}`,
          () => new THREE.CylinderGeometry(rt, rb, h, seg, hs, open, ts, tl));
      },
      cone: (r = 0.5, h = 1, s = 6) => {
        const seg = Math.max(3, Math.min(s, 9));
        return cachedGeo(`cn_${r}_${h}_${seg}`, () => new THREE.ConeGeometry(r, h, seg));
      },
      ico: (r = 0.5, d = 0) => cachedGeo(`ic_${r}_${Math.min(d, 1)}`, () => new THREE.IcosahedronGeometry(r, Math.min(d, 1))),
      dod: (r = 0.5, d = 0) => cachedGeo(`dd_${r}_${Math.min(d, 1)}`, () => new THREE.DodecahedronGeometry(r, Math.min(d, 1))),
      oct: (r = 0.5, d = 0) => cachedGeo(`oc_${r}_${Math.min(d, 1)}`, () => new THREE.OctahedronGeometry(r, Math.min(d, 1))),
      tet: (r = 0.5, d = 0) => cachedGeo(`tt_${r}_${d}`, () => new THREE.TetrahedronGeometry(r, d)),
      torus: (r = 0.5, t = 0.12, rs = 5, ts = 11, arc = Math.PI * 2) => {
        const rseg = Math.max(4, Math.min(rs, 7));
        const tseg = Math.max(8, Math.min(ts, 16));
        return cachedGeo(`tr_${r}_${t}_${rseg}_${tseg}_${arc.toFixed(2)}`, () => new THREE.TorusGeometry(r, t, rseg, tseg, arc));
      },
      ring: (ri = 0.3, ro = 0.5, s = 14) => cachedGeo(`rg_${ri}_${ro}_${s}`, () => new THREE.RingGeometry(ri, ro, Math.min(s, 16))),

      torsoHumanoid: () => cachedGeo('sc_torso_hum_v4', () => paintVerts(buildLathe([
        [0.01, 0.0], [0.22, 0.04], [0.24, 0.16], [0.20, 0.30], [0.28, 0.50], [0.35, 0.67], [0.29, 0.76], [0.14, 0.80], [0.01, 0.81]
      ], 10, { squashZ: 0.72, bendZ: 0.04 }), { top: 0xffffff, bot: 0xb6b0ac, front: 0xffffff, frontWeight: 0.2, inPlace: true })),

      // Sleek fierce deep-keeled dragon torso (narrower laterally, deep predatory chest keel, tucked waist!)
      torsoDragon: () => cachedGeo('sc_torso_drg_v4', () => paintVerts(buildLathe([
        [0.01, -0.92], [0.20, -0.78], [0.34, -0.46], [0.24, -0.10], [0.34, 0.22], [0.42, 0.54], [0.32, 0.80], [0.18, 0.92], [0.01, 0.96]
      ], 10, { squashZ: 0.78, keel: 0.20 }), { top: 0xffffff, bot: 0xbab4aa, inPlace: true })),

      torsoQuad: () => cachedGeo('sc_torso_quad_v4', () => paintVerts(buildLathe([
        [0.01, -0.78], [0.30, -0.66], [0.40, -0.40], [0.32, -0.05], [0.41, 0.35], [0.42, 0.58], [0.23, 0.74], [0.01, 0.78]
      ], 10, { squashZ: 0.88 }), { top: 0xffffff, bot: 0xb4aea8, inPlace: true })),

      limbSeg: () => cachedGeo('sc_limb_seg_v4', () => paintVerts(buildLathe([
        [0.01, 0.0], [0.80, 0.06], [1.06, 0.34], [0.96, 0.66], [0.74, 0.95], [0.01, 1.0]
      ], 7), { top: 0xffffff, bot: 0xbbb6b2, inPlace: true })),

      // Tailored flared layered robe skirt (narrow waist -> deep asymmetric drape pleats!)
      robeSkirt: () => cachedGeo('sc_robe_skirt_v4', () => paintVerts(buildLathe([
        [0.48, 0.0], [0.42, 0.20], [0.34, 0.52], [0.24, 0.84], [0.21, 1.0]
      ], 12, { pleats: 8, pleatAmp: 0.11 }), { top: 0xf8f6f4, bot: 0x989292, inPlace: true })),

      featherBlade: () => cachedGeo('sc_feather_v2', () => buildLeanBlade()),
      featherPlume: () => cachedGeo('sc_feather_plume4', () => buildExtrude([
        [-0.22, 0.0], [-0.30, 0.24], [-0.26, 0.56], [-0.14, 0.78],
        [0.0, 0.86], [0.14, 0.78], [0.26, 0.56], [0.30, 0.24], [0.22, 0.0]
      ], 0.045, 0.014)),

      curvedClaw: () => cachedGeo('sc_claw_v3', () => buildTaperTube([
        [0, 0, 0], [0, -0.06, 0.24], [0, -0.22, 0.46], [0, -0.42, 0.56]
      ], 0.11, 0.012, 5, 5)),

      craggyRock: (r = 0.5) => cachedGeo(`sc_rock2_${r}`, () => paintVerts(buildSculptedSphere(r, 9, 6, 'craggy', 0.20), { top: 0xffffff, bot: 0x9c9894, inPlace: true })),
      brainLobe: (r = 0.5) => cachedGeo(`sc_brain2_${r}`, () => paintVerts(buildSculptedSphere(r, 11, 8, 'brain', 0.13), { top: 0xffffff, bot: 0xc8a4ac, inPlace: true })),
      foliageClump: (r = 0.5) => cachedGeo(`sc_fol2_${r}`, () => paintVerts(buildSculptedSphere(r, 9, 6, 'foliage', 0.17), { top: 0xffffff, bot: 0x98a48c, inPlace: true })),
      domedShell: (r = 0.6) => cachedGeo(`sc_shell2_${r}`, () => paintVerts(buildSculptedSphere(r, 9, 7, 'shell', 0.11), { top: 0xffffff, bot: 0xa49c96, inPlace: true }))
    };

    /* ---- Textured PBR Material Factory (Calibrated Per-Surface Scale & Subtle Bump) ---- */
    function mat(color, opts = {}) {
      const rough = opts.rough !== undefined ? opts.rough : 0.62;
      const metal = opts.metal !== undefined ? opts.metal : 0.10;
      const emissiveInt = opts.emissiveIntensity !== undefined ? opts.emissiveIntensity : (opts.emissive ? 0.6 : 0);

      let texKind = opts.tex;
      if (texKind === undefined) {
        if (emissiveInt >= 0.72 || rough <= 0.16 || opts.transparent) {
          texKind = 'none';
        } else if (metal >= 0.52) {
          texKind = 'metal';
        } else if (rough >= 0.86) {
          texKind = opts.doubleSided ? 'cloth' : 'stone';
        } else if (opts.doubleSided) {
          texKind = 'cloth';
        } else {
          // Default to smooth subtle organic skin rather than heavy bumpy hide!
          texKind = 'skinSmooth';
        }
      }

      const texPair = getSurfaceTextures(texKind);
      const m = new THREE.MeshStandardMaterial({
        color: color,
        roughness: rough,
        metalness: metal,
        map: texPair ? texPair.map : null,
        bumpMap: texPair ? texPair.bump : null,
        bumpScale: opts.bumpScale !== undefined ? opts.bumpScale : (texPair ? texPair.bumpScale : 0),
        emissive: opts.emissive !== undefined ? new THREE.Color(opts.emissive) : new THREE.Color(0x000000),
        emissiveIntensity: emissiveInt,
        transparent: !!opts.transparent || (opts.opacity !== undefined && opts.opacity < 1),
        opacity: opts.opacity !== undefined ? opts.opacity : 1,
        flatShading: opts.flat !== undefined ? opts.flat : false,
        vertexColors: !!opts.vertexColors,
        side: opts.doubleSided ? THREE.DoubleSide : THREE.FrontSide
      });
      m.userData.texKind = texKind;
      m.userData.origColor = m.color.clone();
      m.userData.origEmissive = m.emissive.clone();
      m.userData.origEmissiveIntensity = m.emissiveIntensity;
      m.userData.origOpacity = m.opacity;
      m.userData.origTransparent = m.transparent;
      return m;
    }

    function grp(name = '') {
      const g = new THREE.Group();
      if (name) g.name = name;
      return g;
    }

    function add(parent, geo, material, pos, rot, scl, name) {
      let useMat = material;
      if (geo && geo.attributes && geo.attributes.color && material && !material.vertexColors) {
        if (!material.userData._vcVariant) {
          const clone = material.clone();
          clone.vertexColors = true;
          clone.userData = Object.assign({}, material.userData);
          if (clone.color) clone.userData.origColor = clone.color.clone();
          if (clone.emissive) clone.userData.origEmissive = clone.emissive.clone();
          material.userData._vcVariant = clone;
        }
        useMat = material.userData._vcVariant;
      }
      const mesh = new THREE.Mesh(geo, useMat);
      if (pos) mesh.position.set(pos[0], pos[1], pos[2]);
      if (rot) mesh.rotation.set(rot[0], rot[1], rot[2]);
      if (scl) mesh.scale.set(scl[0], scl[1], scl[2]);
      if (name) mesh.name = name;
      mesh.castShadow = true;
      mesh.receiveShadow = true;
      parent.add(mesh);
      return mesh;
    }

    function createRig(name) {
      const root = grp(name || 'monster_root');
      const body = grp('body');
      root.add(body);
      return {
        root, body,
        head: null, jaw: null, neck: null,
        leftArm: null, rightArm: null, extraArms: [],
        leftLeg: null, rightLeg: null, extraLegs: [],
        leftWing: null, rightWing: null,
        tail: null, tentacles: [], eyestalks: [], extraHeads: [],
        animatedParts: [],
        weapons: [], floating: false, flyHeight: 0, sizeCategory: 'Medium'
      };
    }

    /* ========================================================================
       SHARED ANATOMICAL HELPERS (Teeth, Brows, Curve Spines, Curved Tentacles)
       ======================================================================== */
    const sharedPupilMat = mat(0x060408, { rough: 0.06, metal: 0.15, tex: 'none' });
    const sharedSocketMat = mat(0x160e12, { rough: 0.82, tex: 'skinSmooth' });
    const sharedDarkScleraMat = mat(0x191314, { rough: 0.24, metal: 0.06, tex: 'none' });
    const sharedScleraMat = mat(0xcfc8bc, { rough: 0.18, metal: 0.04, tex: 'none' });
    const sharedCatchMat = mat(0xffffff, { emissive: 0xffffff, emissiveIntensity: 0.95, rough: 0.05, tex: 'none' });
    const sharedToothMat = mat(0xf4eedc, { rough: 0.24, tex: 'bone' });
    const sharedGumMat = mat(0x6c1824, { rough: 0.26, tex: 'skinSmooth' });

    /* ---- SHARED TOOTH ROW HELPER ----
       Upper teeth: tip points DOWN (-Y) & angled slightly BACK (-Z) via rotX = Math.PI + 0.22; root buried 30% in upper gum!
       Lower teeth: tip points UP (+Y) & angled slightly BACK (-Z) via rotX = -0.22; root buried 30% in lower gum! */
    function addToothRow(parent, opts = {}) {
      const upper = opts.upper !== false;
      const toothMat = opts.toothMat || sharedToothMat;
      const count = opts.count || 6; // total teeth across the arch (or pairs along snout)
      const h = opts.len || 0.14;
      const r = opts.radius || 0.032;
      const gumY = opts.gumY || 0;
      const mode = opts.mode || 'arch'; // 'arch' (beholder/mimic curved maw) or 'snout' (left/right sides of dragon snout)

      if (mode === 'snout') {
        const zStart = opts.zStart || 0.24;
        const zEnd = opts.zEnd || 0.85;
        const halfW = opts.halfW || 0.14;
        const pairs = Math.max(2, count);
        for (let i = 0; i < pairs; i++) {
          const u = i / Math.max(1, pairs - 1);
          const z = zStart + u * (zEnd - zStart);
          const wAtZ = halfW * (1 - u * 0.34);
          // Front fangs slightly longer
          const fMul = i === pairs - 1 ? 1.38 : (i === 0 ? 0.85 : 1.0);
          const th = h * fMul;
          const tr = r * fMul;
          const yPos = upper ? (gumY - th * 0.34) : (gumY + th * 0.34);
          const rx = upper ? (Math.PI + 0.22) : -0.22;
          for (const sx of [-1, 1]) {
            add(parent, G.cone(tr, th, 4), toothMat, [sx * wAtZ, yPos, z], [rx, 0, sx * (upper ? -0.10 : 0.10)]);
          }
        }
      } else {
        // Curved semicircular/parabolic dental arch (Beholder, Mimic, Otyugh, Roper)
        const w = opts.width || 0.72;
        const zFront = opts.zFront || 0.86;
        const zCurve = opts.zCurve || 0.14;
        const offsetHalf = !!opts.interlock;
        for (let i = 0; i < count; i++) {
          const u = count === 1 ? 0 : ((i + (offsetHalf ? 0.5 : 0)) / Math.max(1, offsetHalf ? count : count - 1)) * 2 - 1;
          const x = u * w * 0.5;
          const z = zFront - (u * u) * zCurve;
          const fMul = (Math.abs(u) > 0.25 && Math.abs(u) < 0.75) ? 1.24 : 0.94;
          const th = h * fMul;
          const tr = r * fMul;
          const yCurve = (u * u) * (opts.yCurve || 0.04) * (upper ? 1 : -1);
          const yPos = upper ? (gumY + yCurve - th * 0.32) : (gumY + yCurve + th * 0.32);
          const rx = upper ? (Math.PI + 0.22) : -0.22;
          add(parent, G.cone(tr, th, 5), toothMat, [x, yPos, z], [rx, 0, -u * (upper ? 0.14 : -0.14)]);
        }
      }
    }

    /* ---- SHARED SCULPTED CURVED BROW RIDGE HELPER (Replaces ALL Plank Boxes!) ---- */
    function addBrowRidge(parent, opts = {}) {
      const s = opts.scale || 1;
      const bMat = opts.mat;
      const yInner = (opts.yInner !== undefined ? opts.yInner : 0.17) * s;
      const yPeak = (opts.yPeak !== undefined ? opts.yPeak : 0.24) * s;
      const yBack = (opts.yBack !== undefined ? opts.yBack : 0.19) * s;
      const zFront = (opts.zFront !== undefined ? opts.zFront : 0.30) * s;
      const zMid = (opts.zMid !== undefined ? opts.zMid : 0.24) * s;
      const zBack = (opts.zBack !== undefined ? opts.zBack : 0.06) * s;
      const xIn = (opts.xInner !== undefined ? opts.xInner : 0.06) * s;
      const xMid = (opts.xMid !== undefined ? opts.xMid : 0.21) * s;
      const xOut = (opts.xOut !== undefined ? opts.xOut : 0.28) * s;
      const r0 = (opts.rStart || 0.044) * s;
      const r1 = (opts.rEnd || 0.022) * s;

      for (const sx of [-1, 1]) {
        const pts = [
          [sx * xIn, yInner, zFront],
          [sx * xMid, yPeak, zMid],
          [sx * xOut, yBack, zBack]
        ];
        const key = `brow_${sx}_${s.toFixed(2)}_${yInner.toFixed(2)}_${zFront.toFixed(2)}_${xOut.toFixed(2)}`;
        const geo = cachedGeo(key, () => buildTaperTube(pts, r0, r1, 5, 5));
        add(parent, geo, bMat);
      }
    }

    /* ---- SHARED CURVE-EMBEDDED SPINE HELPER (Spines ALWAYS Sit ON & INSIDE the Curve!) ---- */
    function addSpinesAlongCurve(parent, pts, rStart, rEnd, count, spineMat, opts = {}) {
      const vecs = pts.map(p => (p.isVector3 ? p : new THREE.Vector3(p[0], p[1], p[2])));
      const curve = new THREE.CatmullRomCurve3(vecs);
      const uMin = opts.uMin !== undefined ? opts.uMin : 0.12;
      const uMax = opts.uMax !== undefined ? opts.uMax : 0.88;
      const hMul = opts.height || 0.36;
      const wMul = opts.width || 0.26;
      const worldUp = new THREE.Vector3(0, 1, 0);
      const tmpUp = new THREE.Vector3();
      const tmpRight = new THREE.Vector3();
      const tmpFwd = new THREE.Vector3();
      const basis = new THREE.Matrix4();

      for (let i = 0; i < count; i++) {
        const frac = count === 1 ? 0.5 : i / (count - 1);
        const u = uMin + frac * (uMax - uMin);
        const P = curve.getPointAt(u);
        const T = curve.getTangentAt(u).normalize();
        const r = rStart + (rEnd - rStart) * u;

        // Compute dorsal "up" strictly perpendicular to curve tangent T
        tmpUp.copy(worldUp).addScaledVector(T, -worldUp.dot(T));
        if (tmpUp.lengthSq() < 0.01) tmpUp.set(0, 0, -1);
        tmpUp.normalize();
        // Keep dorsal side on upper/outer back (if curve goes mostly up, push spines toward -Z back!)
        if (Math.abs(T.y) > 0.72) {
          tmpUp.set(0, 0.25, -1).addScaledVector(T, -T.dot(new THREE.Vector3(0, 0.25, -1))).normalize();
        }

        // Sweep spine slightly backward along -T while sticking outward along dorsal tmpUp
        const spineDir = tmpUp.clone().multiplyScalar(0.84).addScaledVector(T, -0.54).normalize();
        tmpRight.crossVectors(T, spineDir).normalize();
        if (tmpRight.lengthSq() < 0.01) tmpRight.set(1, 0, 0);
        tmpFwd.crossVectors(spineDir, tmpRight).normalize();

        // Embed root 32% INSIDE the tube radius so it NEVER floats!
        const basePos = P.clone().addScaledVector(tmpUp, r * 0.62);
        const mesh = new THREE.Mesh(G.featherBlade(), spineMat);
        mesh.position.copy(basePos);
        // featherBlade lies in XY plane (thin in Z, tall along +Y), so map blade's +X to tmpFwd (along spine), +Y to spineDir, +Z to tmpRight!
        basis.makeBasis(tmpFwd, spineDir, tmpRight);
        mesh.quaternion.setFromRotationMatrix(basis);
        const taper = 1.0 - frac * (opts.taper || 0.22);
        mesh.scale.set(wMul * taper, hMul * taper, wMul * 0.7 * taper);
        mesh.castShadow = true;
        mesh.receiveShadow = true;
        parent.add(mesh);
      }
    }

    /* ---- SHARED CURVED ORGANIC TENTACLE HELPER (Sinuous Curve + Suckers + Tangent-Aligned Tip!) ---- */
    function makeCurvedTentacle(pts, rStart, rEnd, bodyMat, opts = {}) {
      const root = grp(opts.name || 'tentacle');
      const vecs = pts.map(p => (p.isVector3 ? p : new THREE.Vector3(p[0], p[1], p[2])));
      const curve = new THREE.CatmullRomCurve3(vecs);
      add(root, buildTaperTube(vecs, rStart, rEnd, opts.radialSegs || 6, opts.tubularSegs || 9, { rings: opts.rings || 4, ringAmp: 0.06 }), bodyMat);
      // Overlapping root ball at (0,0,0) so tentacle articulation never gaps
      add(root, G.sphere(rStart * 1.06, 6, 5), bodyMat, [0, 0, 0]);

      if (opts.suckers && opts.suckerMat) {
        const sCount = opts.suckers;
        for (let k = 1; k <= sCount; k++) {
          const u = k / (sCount + 1);
          const P = curve.getPointAt(u);
          const r = rStart + (rEnd - rStart) * u;
          add(root, G.sphere(r * 0.64, 5, 4), opts.suckerMat, [P.x, P.y - r * 0.45, P.z + r * 0.42]);
        }
      }

      const tipPos = curve.getPointAt(1);
      const tipTan = curve.getTangentAt(1).normalize();
      const tipQ = new THREE.Quaternion().setFromUnitVectors(new THREE.Vector3(0, 1, 0), tipTan);
      const tipMat = opts.tipMat || bodyMat;

      if (opts.tip === 'pad') {
        const padHolder = grp('pad_tip');
        padHolder.position.copy(tipPos);
        padHolder.quaternion.copy(tipQ);
        const padGeo = cachedGeo('displacer_pad3', () => buildExtrude([
          [-0.45, 0], [-0.62, 0.55], [0, 1.05], [0.62, 0.55], [0.45, 0]
        ], 0.12, 0.025));
        add(padHolder, padGeo, tipMat, [0, -0.02, 0], [0, 0, 0], [rStart * 2.5, rStart * 3.4, rStart * 2.2]);
        for (let k = -1; k <= 1; k++) {
          add(padHolder, G.curvedClaw(), opts.clawMat || tipMat, [k * rStart * 0.72, rStart * 1.35, rStart * 0.30], [-0.5, k * 0.25, 0], [rStart * 2.4, rStart * 2.4, rStart * 2.4]);
        }
        root.add(padHolder);
      } else if (opts.tip === 'stinger' || opts.tip === 'claw') {
        const stHolder = grp('tip_claw');
        stHolder.position.copy(tipPos);
        stHolder.quaternion.copy(tipQ);
        add(stHolder, G.curvedClaw(), tipMat, [0, 0, 0], [-Math.PI * 0.35, 0, 0], [rStart * 2.6, rStart * 2.6, rStart * 2.6]);
        root.add(stHolder);
      } else if (opts.tip === 'spikes') {
        const spHolder = grp('tip_spikes');
        spHolder.position.copy(tipPos);
        spHolder.quaternion.copy(tipQ);
        for (let k = -1; k <= 1; k++) {
          add(spHolder, G.curvedClaw(), tipMat, [k * rEnd * 1.2, 0, 0], [-0.4, k * 0.5, 0], [rStart * 2.4, rStart * 2.4, rStart * 2.4]);
        }
        root.add(spHolder);
      } else if (opts.tip === 'eye') {
        addDetailedEye(root, rStart * 1.3, tipMat, [tipPos.x, tipPos.y, tipPos.z], { scleraMat: opts.eyeWhiteMat || sharedScleraMat, noSocket: true, slit: true, lean: true });
      }
      return root;
    }

    function addDetailedEye(parent, radius, irisMat, pos, opts = {}) {
      const g = grp('eye');
      g.position.set(pos[0], pos[1], pos[2]);
      if (opts.rotY) g.rotation.y = opts.rotY;
      if (opts.rotX) g.rotation.x = opts.rotX;
      const lean = opts.lean !== undefined ? !!opts.lean : (radius < 0.11);
      const isPredator = !!opts.slit || !!opts.predator;
      const side = opts.side || 0;

      // Deeply seated orbital socket rim (frames the eye inside the skull instead of bulging proud!)
      if (!opts.noSocket) {
        add(g, G.torus(radius * 1.04, radius * 0.28, 4, lean ? 7 : 10), opts.socketMat || sharedSocketMat,
          [0, 0, -radius * 0.20], null, [1.14, 0.88, 0.78]);
      }

      if (isPredator) {
        // Predatory recessed eye: dark orbital sclera + large menacing iris filling ~86% + slit pupil + angry upper eyelid hood!
        const smallEye = radius < 0.065;
        const eSeg = (lean || smallEye) ? 6 : 8;
        const eRing = (lean || smallEye) ? 4 : 6;
        const baseSclera = opts.scleraMat || sharedDarkScleraMat;
        add(g, G.sphere(radius * 0.96, eSeg, eRing), baseSclera, [0, 0, -radius * 0.22], null, [1.04, 0.88, 0.76]);
        add(g, G.sphere(radius * 0.86, eSeg, eRing), irisMat, [0, -radius * 0.02, radius * 0.02], null, [1.02, 0.86, 0.68]);
        if (!opts.noPupil) {
          add(g, G.sphere(radius * 0.44, 4, 4), sharedPupilMat, [0, -radius * 0.02, radius * 0.44], null,
            opts.slit ? [0.26, 1.08, 0.34] : [0.76, 0.76, 0.36]);
        }
        if (!lean && !smallEye) {
          add(g, G.sphere(radius * 0.13, 4, 4), sharedCatchMat, [radius * 0.24, radius * 0.14, radius * 0.56]);
        }
        // Sculpted upper predatory eyelid / brow hood tilted downward toward the nose bridge for menace!
        if (!opts.noHood && !lean) {
          add(g, G.sphere(radius * 1.12, 5, 4), opts.hoodMat || opts.socketMat || sharedSocketMat,
            [0, radius * 0.48, radius * 0.06], [0.22, 0, side * 0.28], [1.18, 0.54, 0.92]);
        }
      } else {
        // Seated humanoid/celestial eye: warm muted sclera recessed in socket + full iris + subtle upper lid (never googly!)
        const smallEye = radius < 0.065;
        const eSeg = (lean || smallEye) ? 6 : 8;
        const eRing = (lean || smallEye) ? 4 : 6;
        const baseSclera = opts.scleraMat || sharedScleraMat;
        add(g, G.sphere(radius * 0.94, eSeg, eRing), baseSclera, [0, 0, -radius * 0.20], null, [1.04, 0.90, 0.78]);
        add(g, G.sphere(radius * 0.78, eSeg, eRing), irisMat, [0, 0, radius * 0.14], null, [1.0, 0.94, 0.72]);
        if (!opts.noPupil) {
          add(g, G.sphere(radius * 0.38, 4, 4), sharedPupilMat, [0, 0, radius * 0.54], null, [0.80, 0.80, 0.38]);
        }
        if (!lean && !smallEye) {
          add(g, G.sphere(radius * 0.13, 4, 4), sharedCatchMat, [radius * 0.20, radius * 0.20, radius * 0.64]);
        }
        if (!opts.noHood && !lean) {
          add(g, G.sphere(radius * 1.04, 5, 4), opts.hoodMat || opts.socketMat || sharedSocketMat,
            [0, radius * 0.52, radius * 0.04], [0.16, 0, side * 0.14], [1.12, 0.40, 0.84]);
        }
      }
      parent.add(g);
      return g;
    }

    /* ---- Sculpted Thick-Based Organic Curved Horn (Sweeps Back Along Skull, Never Overlong Antennae!) ---- */
    function addCurvedHorn(parent, style, len, baseR, hornMat, pos, side = 1) {
      let pts;
      const s = side;
      let r0 = baseR;
      if (style === 'forward') {
        // Black dragon / forward-hooking skull horns: thick base sweeping out then curving boldly forward over brow
        r0 = baseR * 1.24;
        pts = [[0, 0, 0], [s * len * 0.24, len * 0.18, -len * 0.14], [s * len * 0.36, len * 0.34, len * 0.14], [s * len * 0.22, len * 0.42, len * 0.54]];
      } else if (style === 'bull') {
        r0 = baseR * 1.20;
        pts = [[0, 0, 0], [s * len * 0.38, len * 0.10, len * 0.04], [s * len * 0.66, len * 0.32, len * 0.22], [s * len * 0.58, len * 0.60, len * 0.46]];
      } else if (style === 'ram') {
        r0 = baseR * 1.22;
        pts = [[0, 0, 0], [s * len * 0.28, len * 0.24, -len * 0.14], [s * len * 0.46, len * 0.02, -len * 0.32], [s * len * 0.42, -len * 0.22, -len * 0.06], [s * len * 0.52, -len * 0.10, len * 0.22]];
      } else if (style === 'nasal') {
        // Stout curved Blue-Dragon rhino nasal horn (thick base, compact curved sweep — NEVER a thin unicorn spike!)
        r0 = baseR * 1.32;
        pts = [[0, 0, 0], [0, len * 0.22, len * 0.14], [0, len * 0.48, len * 0.12], [0, len * 0.68, -len * 0.06]];
      } else if (style === 'whisker') {
        // Short graceful drooping Gold-Dragon cheek barbels (curves gently DOWNWARD along the cheeks, NOT tall antennae!)
        r0 = baseR * 0.92;
        pts = [[0, 0, 0], [s * len * 0.22, -len * 0.18, len * 0.06], [s * len * 0.36, -len * 0.42, -len * 0.14], [s * len * 0.30, -len * 0.58, -len * 0.38]];
      } else {
        // Classic swept-back dragon horn: thick base sweeping LOW & BACK along the skull line (~1.1x len)!
        r0 = baseR * 1.28;
        pts = [[0, 0, 0], [s * len * 0.16, len * 0.15, -len * 0.32], [s * len * 0.24, len * 0.20, -len * 0.72], [s * len * 0.18, len * 0.28, -len * 1.06]];
      }
      const key = `horn4_${style}_${len.toFixed(2)}_${r0.toFixed(2)}_${s}`;
      const geo = cachedGeo(key, () => buildTaperTube(pts, r0, r0 * 0.08, 6, 8, { rings: style === 'ram' || style === 'swept' || style === 'forward' ? 4 : 0, ringAmp: 0.08 }));
      return add(parent, geo, hornMat, pos);
    }

    /* ---- Sculpted Anatomical Limb (Smooth Tapered Muscle Masses, NO Chainmail Sausage Segments!) ---- */
    function makeLimb(len, rTop, rBot, skinMat, opts = {}) {
      const pivot = grp(opts.name || 'limb');
      const pose = grp('limb_pose');
      if (opts.restRot) pose.rotation.set(opts.restRot[0], opts.restRot[1], opts.restRot[2]);
      pivot.add(pose);

      const half = len * 0.5;
      const midR = (rTop + rBot) * 0.48;
      const jMat = opts.jointMat || skinMat;
      const lowerMat = opts.lowerMat || skinMat;
      const endMat = opts.clawMat || lowerMat;

      if (opts.smoothLeg) {
        // Continuous sculpted muscular haunch-to-ankle curve (for dragons & sleek beasts — NO sausage segments!)
        const bend = opts.bendZ || 0;
        const pts = [
          [0, 0.04, 0],
          [0, -half * 0.52, -bend * 0.6],
          [0, -half * 1.02, bend * 0.85],
          [0, -len, bend * 1.45]
        ];
        const lGeo = buildTaperTube(pts, rTop * (opts.haunch ? 1.24 : 1.04), rBot * 0.96, 7, 8, { bulge: 0.10 });
        add(pose, lGeo, skinMat);
        add(pose, G.sphere(rTop * (opts.haunch ? 1.18 : 1.02), 7, 5), skinMat, [0, 0, 0], null, [1.0, 0.96, opts.haunch ? 1.22 : 1.0]);
      } else {
        // Overlapping shoulder/hip socket cap + sculpted contoured upper & lower limb
        add(pose, G.sphere(rTop * 1.06, 7, 5), skinMat, [0, 0, 0], null, [1.0, 0.95, 1.0]);
        const upperScaleX = opts.haunch ? rTop * 1.18 : rTop;
        const upperScaleZ = opts.haunch ? rTop * 1.28 : rTop;
        add(pose, G.limbSeg(), skinMat, [0, -half, 0], [opts.upperTilt || 0, 0, 0], [upperScaleX, half * 1.08, upperScaleZ]);
        const kneeZ = (opts.bendZ || 0) * 0.38;
        add(pose, G.sphere(midR * 1.04, 6, 5), jMat, [0, -half, kneeZ]);
        add(pose, G.limbSeg(), lowerMat, [0, -len, opts.bendZ || 0], [opts.bendAngle || 0, 0, 0], [midR * 0.88, half * 1.06, midR * 0.88]);
      }

      const footY = -len;
      const footZ = (opts.bendZ || 0) * 1.45;

      if (opts.end === 'claw') {
        add(pose, G.sphere(rBot * 1.22, 7, 5), lowerMat, [0, footY, footZ], null, [1.15, 0.75, 1.32]);
        for (let i = -1; i <= 1; i++) {
          add(pose, G.curvedClaw(), endMat, [i * rBot * 0.72, footY - rBot * 0.14, footZ + rBot * 0.60], [0.22, i * 0.22, 0], [rBot * 2.1, rBot * 2.1, rBot * 2.4]);
        }
      } else if (opts.end === 'hoof') {
        add(pose, G.cyl(rBot * 0.94, rBot * 1.36, rBot * 1.32, 8), endMat, [0, footY - rBot * 0.30, footZ + rBot * 0.16]);
        add(pose, G.torus(rBot * 1.04, rBot * 0.22, 5, 10), lowerMat, [0, footY + rBot * 0.24, footZ + rBot * 0.12], [Math.PI / 2, 0, 0]);
      } else if (opts.end === 'paw') {
        add(pose, G.sphere(rBot * 1.42, 7, 5), lowerMat, [0, footY - rBot * 0.10, footZ + rBot * 0.50], null, [1.18, 0.56, 1.48]);
        for (let i = -1; i <= 1; i++) {
          add(pose, G.curvedClaw(), endMat, [i * rBot * 0.62, footY - rBot * 0.18, footZ + rBot * 1.38], [-0.15, i * 0.16, 0], [rBot * 1.5, rBot * 1.5, rBot * 1.65]);
        }
      } else if (opts.end === 'pincer') {
        const p1 = cachedGeo('pincer_blade3', () => buildTaperTube([[0, 0, 0], [-0.18, -0.22, 0.22], [-0.12, -0.42, 0.52], [0.06, -0.46, 0.68]], 0.13, 0.02, 5, 7));
        add(pose, p1, endMat, [0, footY, footZ], null, [rBot * 4.5, rBot * 4.5, rBot * 4.5]);
        add(pose, p1, endMat, [0, footY, footZ], null, [-rBot * 4.5, rBot * 4.5, rBot * 4.5]);
      } else if (opts.end === 'hook') {
        const hk = cachedGeo('hook_scythe3', () => buildTaperTube([[0, 0, 0], [0, -0.35, 0.22], [0, -0.68, 0.52], [0, -0.82, 0.18]], 0.12, 0.015, 6, 8));
        add(pose, hk, endMat, [0, footY, footZ], null, [rBot * 5.2, rBot * 5.2, rBot * 5.2]);
      } else if (opts.end === 'boot' || opts.end === 'foot') {
        add(pose, G.sphere(rBot * 1.16, 7, 5), endMat, [0, footY - rBot * 0.26, footZ + rBot * 0.44], null, [1.0, 0.64, 1.68]);
        add(pose, G.torus(rBot * 1.12, rBot * 0.24, 5, 10), endMat, [0, footY + rBot * 0.34, footZ], [Math.PI / 2, 0, 0]);
      } else if (opts.end === 'hand') {
        add(pose, G.torus(rBot * 1.08, rBot * 0.22, 4, 8), jMat, [0, footY + rBot * 0.82, footZ], [Math.PI / 2, 0, 0]);
        add(pose, G.box(rBot * 1.55, rBot * 1.35, rBot * 0.88), lowerMat, [0, footY - rBot * 0.15, footZ + rBot * 0.08]);
        add(pose, G.box(rBot * 1.48, rBot * 0.92, rBot * 0.56), lowerMat, [0, footY - rBot * 1.05, footZ + rBot * 0.34], [0.48, 0, 0]);
        add(pose, G.box(rBot * 0.42, rBot * 0.82, rBot * 0.42), lowerMat, [rBot * 0.86, footY - rBot * 0.42, footZ + rBot * 0.42], [0.52, 0, -0.55]);
      }
      if (opts.pauldronMat) {
        add(pose, G.domedShell(rTop * 1.65), opts.pauldronMat, [0, 0.04, 0], null, [1.12, 0.68, 1.04]);
      }
      if (opts.sleeveMat) {
        // Flared draped robe sleeve covering upper arm down to elbow!
        add(pose, G.cyl(rTop * 1.18, rTop * 1.75, half * 1.06, 8), opts.sleeveMat, [0, -half * 0.48, 0]);
      }
      pivot.userData.poseGroup = pose;
      return pivot;
    }

    /* ---- Sculpted Articulated Chain (FIXED Embedded Dorsal Spines Along Exact Segment Vector!) ---- */
    function makeChain(segs, rStart, rEnd, segLen, bodyMat, opts = {}) {
      const root = grp(opts.name || 'chain');
      const joints = [];
      let cur = root;
      const dir = opts.dir || [0, 0, -1];
      const vDir = new THREE.Vector3(dir[0], dir[1], dir[2]).normalize();
      const quat = new THREE.Quaternion().setFromUnitVectors(new THREE.Vector3(0, 1, 0), vDir);
      const curveX = opts.curveX || 0;
      const curveY = opts.curveY || 0;
      const spineMat = opts.spineMat || bodyMat;
      const rSegs = Math.max(5, Math.min(opts.radialSegs || 7, 9));

      // Compute exact dorsal perpendicular vector to vDir so spines ALWAYS sit ON & INSIDE the tail!
      const worldUp = new THREE.Vector3(0, 1, 0);
      const dorsalUp = worldUp.clone().addScaledVector(vDir, -worldUp.dot(vDir));
      if (dorsalUp.lengthSq() < 0.01) dorsalUp.set(0, 0, -1);
      dorsalUp.normalize();
      const spineDir = dorsalUp.clone().multiplyScalar(0.82).addScaledVector(vDir, 0.56).normalize();
      const spRight = new THREE.Vector3().crossVectors(spineDir, vDir).normalize();
      if (spRight.lengthSq() < 0.01) spRight.set(1, 0, 0);
      const spFwd = new THREE.Vector3().crossVectors(spRight, spineDir).normalize();
      const spineBasis = new THREE.Matrix4().makeBasis(spFwd, spineDir, spRight);
      const spineQuat = new THREE.Quaternion().setFromRotationMatrix(spineBasis);

      for (let i = 0; i < segs; i++) {
        const t0 = i / segs;
        const t1 = (i + 1) / segs;
        const r0 = rStart + (rEnd - rStart) * t0;
        const r1 = rStart + (rEnd - rStart) * t1;
        const rMid = (r0 + r1) * 0.5;
        const joint = grp(`seg_${i}`);
        if (i > 0) {
          if (Math.abs(curveY) > 0.001) {
            const holder = grp(`segHold_${i}`);
            holder.position.set(vDir.x * segLen, vDir.y * segLen, vDir.z * segLen);
            holder.rotation.set(curveX, curveY, 0);
            cur.add(holder);
            holder.add(joint);
          } else {
            joint.position.set(vDir.x * segLen, vDir.y * segLen, vDir.z * segLen);
            joint.rotation.set(curveX, 0, 0);
            cur.add(joint);
          }
        } else {
          cur.add(joint);
        }
        joints.push(joint);

        const segMesh = new THREE.Mesh(G.cyl(r1, r0, segLen * 1.14, rSegs), bodyMat);
        segMesh.castShadow = true;
        segMesh.receiveShadow = true;
        segMesh.quaternion.copy(quat);
        segMesh.position.copy(vDir.clone().multiplyScalar(segLen * 0.5));
        joint.add(segMesh);
        add(joint, G.sphere(r0 * 1.03, 6, 5), bodyMat, [0, 0, 0]);

        if (opts.spines && i < segs - 1) {
          // Embedded 35% inside segment midpoint along exact dorsal normal — NEVER floats beside tail!
          const sp = new THREE.Mesh(G.featherBlade(), spineMat);
          sp.position.copy(vDir).multiplyScalar(segLen * 0.5).addScaledVector(dorsalUp, rMid * 0.62);
          sp.quaternion.copy(spineQuat);
          sp.scale.set(rMid * 2.0, rMid * 2.4, rMid * 1.1);
          sp.castShadow = true; sp.receiveShadow = true;
          joint.add(sp);
        }
        if (opts.rings) {
          const rg = new THREE.Mesh(G.torus(rMid * 1.02, rMid * 0.14, 4, 8), spineMat);
          rg.position.copy(vDir).multiplyScalar(segLen * 0.5);
          rg.quaternion.copy(quat);
          rg.rotateX(Math.PI / 2);
          joint.add(rg);
        }
        cur = joint;
      }

      const tipBase = [vDir.x * segLen * 0.86, vDir.y * segLen * 0.86, vDir.z * segLen * 0.86];
      const tipMat = opts.tipMat || spineMat;
      const rTip = Math.max(rEnd * 2.1, rStart * 0.36);

      if (opts.tip === 'stinger') {
        const stg = cachedGeo('tail_stinger3', () => buildTaperTube([[0, 0, 0], [0, 0.25, -0.18], [0, 0.48, 0.08], [0, 0.42, 0.34]], 0.12, 0.012, 5, 7));
        add(cur, stg, tipMat, tipBase, null, [segLen * 2.1, segLen * 2.1, segLen * 2.1]);
      } else if (opts.tip === 'club') {
        // Armored flanged draconic/ankylosaur bone tail-mace solidly capped on the tail end (never floating!)
        const clubGrp = grp('tail_club');
        clubGrp.position.set(tipBase[0], tipBase[1], tipBase[2]);
        clubGrp.quaternion.copy(quat);
        add(clubGrp, G.craggyRock(rTip * 1.55), tipMat, [0, rTip * 1.15, 0], null, [1.05, 1.35, 1.05]);
        for (let k = 0; k < 4; k++) {
          const ang = (k / 4) * Math.PI * 2 + Math.PI / 4;
          add(clubGrp, G.cone(rTip * 0.42, rTip * 1.25, 4), tipMat,
            [Math.cos(ang) * rTip * 1.18, rTip * 1.18, Math.sin(ang) * rTip * 1.18],
            [Math.sin(ang) * 1.25, 0, -Math.cos(ang) * 1.25]);
        }
        cur.add(clubGrp);
      } else if (opts.tip === 'pad') {
        const padGeo = cachedGeo('displacer_pad3', () => buildExtrude([
          [-0.45, 0], [-0.62, 0.55], [0, 1.05], [0.62, 0.55], [0.45, 0]
        ], 0.12, 0.025));
        add(cur, padGeo, tipMat, tipBase, [Math.PI / 2, 0, 0], [rStart * 2.4, segLen * 1.4, rStart * 2.2]);
        for (let k = -1; k <= 1; k++) {
          add(cur, G.curvedClaw(), opts.clawMat || tipMat, [tipBase[0] + k * rStart * 0.65, tipBase[1] - rStart * 0.2, tipBase[2] + segLen * 0.45], [0.4, k * 0.25, 0], [rStart * 2.3, rStart * 2.3, rStart * 2.3]);
        }
      } else if (opts.tip === 'eye') {
        addDetailedEye(cur, rStart * 1.55, tipMat, tipBase, { scleraMat: opts.eyeWhiteMat || sharedScleraMat, noSocket: true, slit: true, lean: true });
      } else if (opts.tip === 'fin') {
        // Sweeping double-lobed draconic/aquatic tail fin solidly attached along tail axis
        const finGrp = grp('tail_fin');
        finGrp.position.set(tipBase[0], tipBase[1], tipBase[2]);
        finGrp.quaternion.copy(quat);
        const finGeo = cachedGeo('tail_fin_blade4', () => buildExtrude([
          [0, -0.08], [0.22, 0.26], [0.46, 0.78], [0.10, 0.64], [0, 0.92], [-0.10, 0.64], [-0.46, 0.78], [-0.22, 0.26]
        ], 0.042, 0.012));
        add(finGrp, finGeo, tipMat, [0, 0, 0], [0, Math.PI / 2, 0], [rTip * 3.8, segLen * 1.85, 1]);
        cur.add(finGrp);
      } else if (opts.tip === 'spade') {
        // Sleek double-edged beveled draconic arrow-spade rooted solidly inside tail tip
        const spGrp = grp('tail_spade');
        spGrp.position.set(tipBase[0], tipBase[1], tipBase[2]);
        spGrp.quaternion.copy(quat);
        const spGeo = cachedGeo('devil_spade4', () => buildExtrude([
          [0, -0.06], [0.40, 0.28], [0.16, 0.44], [0, 1.02], [-0.16, 0.44], [-0.40, 0.28]
        ], 0.055, 0.016));
        add(spGrp, spGeo, tipMat, [0, 0, 0], [0, 0, 0], [rTip * 2.8, segLen * 1.75, 1]);
        cur.add(spGrp);
      } else if (opts.tip === 'spikes') {
        // Wicked attached tri-blade barbed tail-lance (replaces floating claws on Red/Black/White dragons!)
        const lanceGrp = grp('tail_lance');
        lanceGrp.position.set(tipBase[0], tipBase[1], tipBase[2]);
        lanceGrp.quaternion.copy(quat);
        const lanceGeo = cachedGeo('dragon_tail_lance4', () => buildExtrude([
          [0, -0.08], [0.24, 0.16], [0.36, 0.32], [0.14, 0.36], [0.26, 0.60], [0.10, 0.62],
          [0, 1.05], [-0.10, 0.62], [-0.26, 0.60], [-0.14, 0.36], [-0.36, 0.32], [-0.24, 0.16]
        ], 0.052, 0.014));
        // Crossed dorsal + lateral barbed tail blades tightly fused at the tip!
        add(lanceGrp, lanceGeo, tipMat, [0, 0, 0], [0, 0, 0], [rTip * 2.5, segLen * 1.78, 1]);
        add(lanceGrp, lanceGeo, tipMat, [0, 0, 0], [0, Math.PI / 2, 0], [rTip * 2.1, segLen * 1.52, 1]);
        cur.add(lanceGrp);
      } else if (opts.tip === 'flame') {
        const flGrp = grp('tail_flame');
        flGrp.position.set(tipBase[0], tipBase[1], tipBase[2]);
        flGrp.quaternion.copy(quat);
        add(flGrp, G.featherBlade(), tipMat, [0, -0.04, 0], [0, 0, 0], [rTip * 3.2, segLen * 1.9, rTip * 2.4]);
        cur.add(flGrp);
      }

      root.userData.joints = joints;
      return root;
    }

    /* ---- HIGH-CRAFT SCULPTED WINGS (Fixed Outward Normals on All Wing Arms & Spars!) ---- */
    function makeWing(style, span, chord, boneMat, memMat, side, restRot) {
      const pivot = grp(side < 0 ? 'leftWing' : 'rightWing');
      const pose = grp('wing_pose');
      if (restRot) pose.rotation.set(restRot[0], restRot[1], restRot[2]);
      pivot.add(pose);
      const s = side;

      add(pose, G.sphere(0.08 * span, 7, 5), boneMat, [0, 0, 0]);

      if (style === 'bat' || style === 'dragon') {
        const elbow = [s * span * 0.24, span * 0.22, -0.06];
        const wrist = [s * span * 0.48, span * 0.42, -0.04];
        const armGeo = cachedGeo(`w3_arm_${span.toFixed(2)}_${s}`, () =>
          buildTaperTube([[0, 0, 0], elbow, wrist], 0.070 * span, 0.044 * span, 6, 7));
        add(pose, armGeo, boneMat);
        add(pose, G.curvedClaw(), boneMat, wrist, [-0.5, 0, -s * 0.4], [0.22 * span, 0.22 * span, 0.22 * span]);

        const tips = [
          [s * span * 1.04, span * 0.28, -0.22],
          [s * span * 0.92, -span * 0.16, -0.32],
          [s * span * 0.64, -span * 0.36, -0.26],
          [s * span * 0.28, -span * 0.42, -0.14]
        ];
        tips.forEach((tip, i) => {
          const mid = [
            (wrist[0] + tip[0]) * 0.5 + s * 0.04 * span,
            (wrist[1] + tip[1]) * 0.5 + 0.08 * span,
            (wrist[2] + tip[2]) * 0.5 - 0.04 * span
          ];
          const sparGeo = cachedGeo(`w3_sp_${span.toFixed(2)}_${s}_${i}`, () =>
            buildTaperTube([wrist, mid, tip], 0.032 * span, 0.010 * span, 5, 6));
          add(pose, sparGeo, boneMat);
          if (i > 0) {
            const webGeo = cachedGeo(`w3_web_${span.toFixed(2)}_${s}_${i}`, () =>
              paintVerts(buildWebMembrane(wrist, tips[i - 1], tip, 0.26), { top: 0xffffff, bot: 0xc29898, inPlace: true }));
            add(pose, webGeo, memMat);
          }
        });
        const innerWeb = cachedGeo(`w3_in_${span.toFixed(2)}_${s}`, () =>
          paintVerts(buildWebMembrane(wrist, tips[3], [s * 0.04, -span * 0.36, -0.05], 0.28), { top: 0xffffff, bot: 0xc29898, inPlace: true }));
        add(pose, innerWeb, memMat);

      } else if (style === 'feathered') {
        const armGeo = cachedGeo(`fw3_arm_${span.toFixed(2)}_${s}`, () =>
          buildTaperTube([[0, 0, 0], [s * span * 0.32, span * 0.28, -0.06], [s * span * 0.72, span * 0.18, -0.14]], 0.082 * span, 0.034 * span, 6, 7));
        add(pose, armGeo, boneMat);

        const primaries = 9;
        for (let i = 0; i < primaries; i++) {
          const u = i / (primaries - 1);
          const bx = s * span * (0.12 + u * 0.72);
          const by = span * (0.10 + Math.sin(u * Math.PI * 0.78) * 0.24);
          const bz = -0.06 - u * 0.12;
          const fLen = chord * (0.68 + Math.sin(u * Math.PI) * 0.56);
          add(pose, G.featherBlade(), i % 2 === 0 ? memMat : boneMat,
            [bx, by, bz], [0.10, -s * 0.16, Math.PI + s * (0.22 + u * 0.92)],
            [span * 0.82, fLen, span * 0.62]);
        }
        for (let i = 0; i < 6; i++) {
          const u = i / 5;
          add(pose, G.featherBlade(), boneMat,
            [s * span * (0.10 + u * 0.56), span * (0.16 + Math.sin(u * Math.PI * 0.8) * 0.18), -0.02 - u * 0.08],
            [0.06, -s * 0.12, Math.PI + s * (0.28 + u * 0.75)],
            [span * 0.68, chord * 0.54, span * 0.55]);
        }

      } else if (style === 'insect') {
        const upGeo = cachedGeo(`iw3_u_${span.toFixed(2)}_${s}`, () => buildExtrude([
          [0, 0], [s * span * 0.45, span * 0.34], [s * span * 0.96, span * 0.26], [s * span * 0.82, -span * 0.06], [s * span * 0.24, -span * 0.04]
        ], 0.010, 0.003));
        const loGeo = cachedGeo(`iw3_l_${span.toFixed(2)}_${s}`, () => buildExtrude([
          [0, -0.02], [s * span * 0.58, -span * 0.04], [s * span * 0.66, -span * 0.32], [s * span * 0.22, -span * 0.34]
        ], 0.010, 0.003));
        add(pose, upGeo, memMat, [0, 0.08, -0.06], [0.12, -s * 0.18, 0]);
        add(pose, loGeo, memMat, [0, 0.04, -0.08], [0.12, -s * 0.18, 0]);
        const vein = cachedGeo(`iw3_v_${span.toFixed(2)}_${s}`, () => buildTaperTube([[0, 0.08, -0.04], [s * span * 0.48, span * 0.26, -0.06], [s * span * 0.92, span * 0.24, -0.14]], 0.022 * span, 0.006 * span, 5, 6));
        add(pose, vein, boneMat);

      } else if (style === 'skeletal') {
        const elbow = [s * span * 0.24, span * 0.24, -0.06];
        const wrist = [s * span * 0.48, span * 0.40, -0.05];
        add(pose, buildTaperTube([[0, 0, 0], elbow, wrist], 0.058 * span, 0.038 * span, 5, 6), boneMat);
        const tips = [
          [s * span * 0.98, span * 0.24, -0.22],
          [s * span * 0.86, -span * 0.18, -0.28],
          [s * span * 0.58, -span * 0.36, -0.22],
          [s * span * 0.26, -span * 0.40, -0.14]
        ];
        tips.forEach((tip, i) => {
          add(pose, buildTaperTube([wrist, [(wrist[0] + tip[0]) * 0.5, (wrist[1] + tip[1]) * 0.5 + 0.06 * span, -0.15], tip], 0.026 * span, 0.01 * span, 5, 6), boneMat);
          if (i > 0 && i < 3) {
            add(pose, buildWebMembrane(wrist, tips[i - 1], tip, 0.55), memMat);
          }
        });

      } else {
        // 'energy' / blazing demonic flame-wings (Balor, Vampire Umbral Lord, Shadow Dragon, Ice Mephit):
        // Full articulated skeletal wing arm + thumb claw + 4 finger spars with ATTACHED glowing membranes & root-embedded flame plumes (ZERO detached floating feathers!)
        const elbow = [s * span * 0.25, span * 0.24, -0.06];
        const wrist = [s * span * 0.50, span * 0.44, -0.04];
        const armGeo = cachedGeo(`ew5_arm_${span.toFixed(2)}_${s}`, () =>
          buildTaperTube([[0, 0, 0], elbow, wrist], 0.072 * span, 0.044 * span, 6, 7));
        add(pose, armGeo, boneMat);
        add(pose, G.curvedClaw(), boneMat, wrist, [-0.45, 0, -s * 0.35], [0.22 * span, 0.22 * span, 0.22 * span]);

        const tips = [
          [s * span * 1.02, span * 0.30, -0.20],
          [s * span * 0.90, -span * 0.14, -0.30],
          [s * span * 0.62, -span * 0.34, -0.24],
          [s * span * 0.26, -span * 0.40, -0.14]
        ];
        tips.forEach((tip, i) => {
          const mid = [
            (wrist[0] + tip[0]) * 0.5 + s * 0.04 * span,
            (wrist[1] + tip[1]) * 0.5 + 0.07 * span,
            (wrist[2] + tip[2]) * 0.5 - 0.04 * span
          ];
          const sparGeo = cachedGeo(`ew5_sp_${span.toFixed(2)}_${s}_${i}`, () =>
            buildTaperTube([wrist, mid, tip], 0.030 * span, 0.010 * span, 5, 6));
          add(pose, sparGeo, boneMat);
          if (i > 0) {
            const webGeo = cachedGeo(`ew5_web_${span.toFixed(2)}_${s}_${i}`, () =>
              paintVerts(buildWebMembrane(wrist, tips[i - 1], tip, 0.34), { top: 0xffffff, bot: 0xffc898, inPlace: true }));
            add(pose, webGeo, memMat);
          }
        });
        const innerWeb = cachedGeo(`ew5_in_${span.toFixed(2)}_${s}`, () =>
          paintVerts(buildWebMembrane(wrist, tips[3], [s * 0.04, -span * 0.34, -0.05], 0.32), { top: 0xffffff, bot: 0xffc898, inPlace: true }));
        add(pose, innerWeb, memMat);
        // Flame/energy crown plumes rooted DIRECTLY ON the bone arm curve (shoulder -> elbow -> wrist!)
        const armCurve = new THREE.CatmullRomCurve3([new THREE.Vector3(0, 0, 0), new THREE.Vector3(...elbow), new THREE.Vector3(...wrist)]);
        for (let f = 0; f < 4; f++) {
          const u = 0.22 + (f / 3) * 0.74;
          const P = armCurve.getPointAt(u);
          add(pose, G.featherBlade(), memMat, [P.x, P.y - 0.02 * span, P.z], [0.10, -s * 0.16, -s * (0.28 + u * 0.45)], [span * 0.44, chord * (0.42 + u * 0.22), span * 0.38]);
        }
      }
      return pivot;
    }

    /* ---- HIGH-CRAFT FIERCE BEAST / DRAGON HEAD (Curved Brows + Shared Interlocking Teeth!) ---- */
    function makeJawedHead(opts = {}) {
      const head = grp(opts.name || 'head');
      const s = opts.scale || 1;
      const skin = opts.skinMat;
      const accent = opts.accentMat || skin;
      const eyeM = opts.eyeMat || mat(0xffaa22, { emissive: 0xff8800, emissiveIntensity: 0.95, rough: 0.12, tex: 'none' });
      const toothM = opts.toothMat || sharedToothMat;
      const gumM = sharedGumMat;
      const snoutLen = (opts.snoutLen || 0.88) * s;

      // Angular predatory cranium + flared snout + sculpted nasal crest
      add(head, G.sphere(0.35 * s, 9, 7), skin, [0, 0.10 * s, -0.05 * s], null, [0.92, 0.82, 1.18]);
      add(head, G.cyl(0.14 * s, 0.26 * s, snoutLen, 7), skin, [0, 0.04 * s, 0.22 * s + snoutLen * 0.44], [Math.PI / 2, 0, 0], [1.04, 1.0, 0.62]);
      add(head, G.sphere(0.15 * s, 7, 5), skin, [0, 0.05 * s, 0.22 * s + snoutLen * 0.90], null, [1.06, 0.64, 0.86]);
      add(head, G.cyl(0.052 * s, 0.105 * s, snoutLen * 0.84, 5), accent, [0, 0.15 * s, 0.20 * s + snoutLen * 0.40], [Math.PI / 2 + 0.08, 0, 0], [0.80, 1, 0.54]);

      // SCULPTED CURVED BROW RIDGES hugging the skull above deeply recessed predatory eyes!
      addBrowRidge(head, {
        scale: s, mat: accent,
        xInner: 0.06, xMid: 0.23, xOut: 0.31,
        yInner: 0.16, yPeak: 0.24, yBack: 0.19,
        zFront: 0.36, zMid: 0.22, zBack: -0.04,
        rStart: 0.048, rEnd: 0.024
      });

      for (const sx of [-1, 1]) {
        // Seated deeply under brow ridge, angled flush along the skull cheek, hooded for cold predatory menace!
        addDetailedEye(head, 0.086 * s, eyeM, [sx * 0.205 * s, 0.125 * s, 0.215 * s], {
          slit: true, side: sx, rotY: sx * 0.34, hoodMat: skin,
          lean: !!opts.leanEyes, noSocket: !!opts.leanEyes
        });
        add(head, G.cone(0.056 * s, 0.22 * s, 4), accent, [sx * 0.23 * s, -0.02 * s, -0.08 * s], [-1.35, sx * 0.42, -sx * 0.62]);
      }

      // Upper palate & properly oriented UPPER fangs (pointing down & slightly back, roots embedded in gum!)
      add(head, G.box(0.24 * s, 0.04 * s, snoutLen * 0.78), gumM, [0, -0.03 * s, 0.24 * s + snoutLen * 0.40]);
      const tCount = opts.teeth !== undefined ? opts.teeth : 4;
      addToothRow(head, {
        upper: true, mode: 'snout', count: tCount,
        gumY: -0.04 * s, zStart: 0.28 * s, zEnd: 0.26 * s + snoutLen * 0.82,
        halfW: 0.145 * s, len: 0.135 * s, radius: 0.032 * s, toothMat: toothM
      });

      // Articulated Sculpted Lower Jaw (rest rotation 0,0,0 -> positive X opens downward!)
      const jaw = grp('jaw');
      jaw.position.set(0, -0.10 * s, 0.06 * s);
      add(jaw, G.cyl(0.11 * s, 0.21 * s, snoutLen * 0.94, 7), skin, [0, -0.04 * s, snoutLen * 0.44], [Math.PI / 2, 0, 0], [1.0, 1, 0.54]);
      add(jaw, G.box(0.18 * s, 0.04 * s, snoutLen * 0.78), opts.tongueMat || gumM, [0, 0.02 * s, snoutLen * 0.46]);
      addToothRow(jaw, {
        upper: false, mode: 'snout', count: Math.max(2, tCount - 1),
        gumY: 0.02 * s, zStart: 0.20 * s, zEnd: 0.18 * s + snoutLen * 0.72,
        halfW: 0.115 * s, len: 0.105 * s, radius: 0.026 * s, toothMat: toothM
      });
      if (opts.chinSpikes) {
        add(jaw, G.cone(0.052 * s, 0.28 * s, 5), accent, [0, -0.14 * s, snoutLen * 0.56], [Math.PI + 0.36, 0, 0]);
        add(jaw, G.cone(0.038 * s, 0.20 * s, 5), accent, [-0.11 * s, -0.11 * s, snoutLen * 0.36], [Math.PI + 0.42, 0, 0.25]);
        add(jaw, G.cone(0.038 * s, 0.20 * s, 5), accent, [0.11 * s, -0.11 * s, snoutLen * 0.36], [Math.PI + 0.42, 0, -0.25]);
      }
      head.add(jaw);

      const hMat = opts.hornMat || accent;
      const hs = opts.hornStyle || 'none';
      const hl = (opts.hornLen || 0.80) * s;

      if (hs === 'swept') {
        // RED DRAGON & classic horned dragons: thick swept-back twin horns (~1-1.3x head length) + cheek horns
        for (const sx of [-1, 1]) {
          addCurvedHorn(head, 'swept', hl * 0.96, 0.092 * s, hMat, [sx * 0.18 * s, 0.24 * s, -0.08 * s], sx);
          if (opts.doubleHorns) addCurvedHorn(head, 'swept', hl * 0.54, 0.056 * s, hMat, [sx * 0.25 * s, 0.10 * s, -0.12 * s], sx);
        }
      } else if (hs === 'forward') {
        // BLACK DRAGON: thick dramatic forward-hooking bull/skull horns + low temporal ridges
        for (const sx of [-1, 1]) {
          addCurvedHorn(head, 'forward', hl * 0.98, 0.088 * s, hMat, [sx * 0.20 * s, 0.24 * s, -0.06 * s], sx);
          addCurvedHorn(head, 'swept', hl * 0.44, 0.048 * s, hMat, [sx * 0.24 * s, 0.08 * s, -0.14 * s], sx);
        }
      } else if (hs === 'nasal') {
        // BLUE DRAGON: stout curved rhino nasal horn on snout + thick swept temple horns + flared ear frills!
        addCurvedHorn(head, 'nasal', hl * 0.88, 0.096 * s, hMat, [0, 0.19 * s, 0.22 * s + snoutLen * 0.50], 1);
        const earFrillGeo = cachedGeo('blue_ear_frill4', () => buildExtrude([
          [0, 0], [0.16, -0.08], [0.46, 0.18], [0.34, 0.42], [0.06, 0.26]
        ], 0.045, 0.012));
        for (const sx of [-1, 1]) {
          addCurvedHorn(head, 'swept', hl * 0.66, 0.068 * s, hMat, [sx * 0.19 * s, 0.24 * s, -0.10 * s], sx);
          add(head, earFrillGeo, accent, [sx * 0.24 * s, 0.10 * s, -0.10 * s], [0.12, -sx * 0.58, 0], [sx * 0.72 * s, 0.72 * s, 0.72 * s]);
        }
      } else if (hs === 'finCrest') {
        // GREEN DRAGON: continuous swept-back serrated dorsal skull crest + sleek jaw ridges (NOT tall spikes!)
        const crestPlateGeo = cachedGeo('green_crest_plate4', () => buildExtrude([
          [0, 0], [0.32, 0.06], [0.18, 0.48], [-0.14, 0.36], [-0.24, 0.02]
        ], 0.055, 0.014));
        for (let i = 0; i < 4; i++) {
          const frac = i / 3;
          add(head, crestPlateGeo, hMat, [0, (0.24 - frac * 0.06) * s, (0.14 - frac * 0.42) * s], [-0.24 - frac * 0.18, Math.PI / 2, 0],
            [0.64 * s, (0.58 + (1 - frac) * 0.30) * Math.min(hl, 1.05 * s), 0.64 * s]);
        }
        for (const sx of [-1, 1]) {
          addCurvedHorn(head, 'swept', hl * 0.56, 0.058 * s, hMat, [sx * 0.22 * s, 0.14 * s, -0.12 * s], sx);
        }
      } else if (hs === 'iceCrest') {
        // WHITE DRAGON: compact jagged glacial brow-crown + thick low swept twin horns (NOT whiskers/antennae!)
        const icePlateGeo = cachedGeo('white_ice_crest4', () => buildExtrude([
          [-0.18, 0], [0.18, 0], [0.10, 0.42], [0, 0.54], [-0.12, 0.38]
        ], 0.065, 0.016));
        add(head, icePlateGeo, hMat, [0, 0.24 * s, -0.06 * s], [-0.72, 0, 0], [0.82 * s, Math.min(hl, 1.05 * s) * 0.85, 0.78 * s]);
        for (const sx of [-1, 1]) {
          addCurvedHorn(head, 'swept', hl * 0.74, 0.088 * s, hMat, [sx * 0.18 * s, 0.24 * s, -0.06 * s], sx);
          add(head, icePlateGeo, accent, [sx * 0.24 * s, 0.14 * s, -0.10 * s], [-0.88, -sx * 0.34, -sx * 0.52], [0.58 * s, Math.min(hl, 1.0 * s) * 0.64, 0.60 * s]);
        }
      } else if (hs === 'whiskers') {
        // GOLD DRAGON: smooth thick swept-back noble horns + SHORT drooping cheek barbels (NEVER long antennae!)
        for (const sx of [-1, 1]) {
          addCurvedHorn(head, 'swept', hl * 0.90, 0.082 * s, hMat, [sx * 0.18 * s, 0.24 * s, -0.10 * s], sx);
          addCurvedHorn(head, 'whisker', Math.min(hl, 0.95 * s) * 0.74, 0.032 * s, accent, [sx * 0.18 * s, -0.01 * s, 0.20 * s + snoutLen * 0.56], sx);
        }
      } else if (hs === 'silverCrest') {
        // SILVER DRAGON: noble swept metallic fluted crest + thick swept temple horns
        const silCrestGeo = cachedGeo('silver_crest_plate4', () => buildExtrude([
          [0, 0], [0.28, 0.04], [0.06, 0.44], [-0.22, 0.26], [-0.22, 0]
        ], 0.05, 0.014));
        for (let i = 0; i < 4; i++) {
          const frac = i / 3;
          add(head, silCrestGeo, hMat, [0, (0.25 - frac * 0.05) * s, (0.16 - frac * 0.40) * s], [-0.22 - frac * 0.16, Math.PI / 2, 0],
            [0.62 * s, (0.56 + (1 - frac) * 0.26) * Math.min(hl, 1.05 * s), 0.62 * s]);
        }
        for (const sx of [-1, 1]) {
          addCurvedHorn(head, 'swept', hl * 0.80, 0.074 * s, hMat, [sx * 0.21 * s, 0.22 * s, -0.10 * s], sx);
        }
      } else if (hs === 'brassPlates') {
        // BRASS DRAGON: iconic broad horizontal swept-back cranial brow plates hugging the skull backward (NO bunny ears!)
        const brassPlateGeo = cachedGeo('brass_brow_plate4', () => buildExtrude([
          [0, 0], [0.22, -0.06], [0.56, 0.08], [0.78, 0.34], [0.48, 0.46], [0.12, 0.30]
        ], 0.065, 0.016));
        for (const sx of [-1, 1]) {
          add(head, brassPlateGeo, hMat, [sx * 0.14 * s, 0.21 * s, 0.02 * s], [0.18, sx * 1.18, -sx * 0.24], [sx * hl * 0.92, hl * 0.72, 0.75 * s]);
          add(head, brassPlateGeo, accent, [sx * 0.22 * s, 0.06 * s, -0.06 * s], [0.08, sx * 1.06, -sx * 0.46], [sx * hl * 0.62, hl * 0.48, 0.62 * s]);
        }
      } else if (hs === 'bronzeFrill') {
        // BRONZE DRAGON: thick swept brow horns + sleek fluted swept-back cheek fins (NO fan of thin needles!)
        const bronzeFinGeo = cachedGeo('bronze_cheek_fin4', () => buildExtrude([
          [0, 0], [0.36, -0.10], [0.64, 0.08], [0.54, 0.28], [0.18, 0.26]
        ], 0.052, 0.014));
        for (const sx of [-1, 1]) {
          addCurvedHorn(head, 'swept', hl * 0.80, 0.080 * s, hMat, [sx * 0.19 * s, 0.24 * s, -0.10 * s], sx);
          add(head, bronzeFinGeo, accent, [sx * 0.23 * s, 0.12 * s, -0.06 * s], [0.14, sx * 1.12, -sx * 0.18], [sx * hl * 0.78, hl * 0.62, 0.68 * s]);
          add(head, bronzeFinGeo, hMat, [sx * 0.24 * s, 0.00 * s, -0.08 * s], [0.06, sx * 1.04, -sx * 0.34], [sx * hl * 0.64, hl * 0.50, 0.60 * s]);
        }
      } else if (hs === 'copperRidges') {
        // COPPER DRAGON: thick segmented swept-back horns + sculpted swept cheek-ridge plates
        const copRidgeGeo = cachedGeo('copper_cheek_ridge4', () => buildExtrude([
          [0, 0], [0.42, -0.04], [0.54, 0.16], [0.22, 0.22]
        ], 0.050, 0.014));
        for (const sx of [-1, 1]) {
          addCurvedHorn(head, 'swept', hl * 0.90, 0.086 * s, hMat, [sx * 0.19 * s, 0.24 * s, -0.08 * s], sx);
          add(head, copRidgeGeo, accent, [sx * 0.24 * s, 0.04 * s, -0.04 * s], [0.10, sx * 1.08, -sx * 0.26], [sx * hl * 0.72, hl * 0.56, 0.62 * s]);
        }
      } else if (hs === 'bull') {
        for (const sx of [-1, 1]) addCurvedHorn(head, 'bull', Math.min(hl, 1.18 * s) * 0.96, 0.088 * s, hMat, [sx * 0.24 * s, 0.24 * s, 0.0], sx);
      } else if (hs === 'ram') {
        for (const sx of [-1, 1]) addCurvedHorn(head, 'ram', Math.min(hl, 1.20 * s) * 1.04, 0.088 * s, hMat, [sx * 0.22 * s, 0.24 * s, -0.02 * s], sx);
      } else if (hs === 'ears') {
        for (const sx of [-1, 1]) {
          add(head, G.featherBlade(), accent, [sx * 0.22 * s, 0.30 * s, -0.04 * s], [0.15, sx * 0.3, -sx * 0.25], [0.45 * s, 0.42 * s, 0.45 * s]);
        }
      } else if (hs === 'mane') {
        for (let k = 0; k < 12; k++) {
          const ang = (k / 12) * Math.PI * 2;
          add(head, G.featherBlade(), hMat, [Math.cos(ang) * 0.32 * s, 0.08 * s + Math.sin(ang) * 0.32 * s, -0.08 * s], [-0.42, 0, ang - Math.PI / 2], [0.55 * s, 0.52 * s, 0.55 * s]);
        }
      } else if (hs === 'antlers') {
        for (const sx of [-1, 1]) {
          addCurvedHorn(head, 'bull', hl * 1.18, 0.052 * s, hMat, [sx * 0.20 * s, 0.32 * s, -0.02 * s], sx);
          add(head, G.cone(0.032 * s, hl * 0.50, 5), hMat, [sx * 0.50 * s, 0.64 * s, 0.16 * s], [0.35, 0, -sx * 0.15]);
          add(head, G.cone(0.026 * s, hl * 0.42, 5), hMat, [sx * 0.35 * s, 0.56 * s, 0.06 * s], [0.25, 0, sx * 0.2]);
        }
      }

      return { head, jaw };
    }

    /* ---- FIERCE RAPTOR / OWLBEAR BEAKED HEAD (Proportioned Dark Hooked Beak + Curved Brow Ridge!) ---- */
    function makeBeakedHead(opts = {}) {
      const head = grp(opts.name || 'head');
      const s = opts.scale || 1;
      const skin = opts.skinMat;
      const beakMat = opts.beakMat || mat(0x3a3228, { rough: 0.30, metal: 0.12, tex: 'bone' });
      const eyeM = opts.eyeMat || mat(0xffcc22, { emissive: 0xffaa00, emissiveIntensity: 0.95, rough: 0.12, tex: 'none' });

      add(head, G.sphere(0.38 * s, 11, 8), skin, [0, 0.06 * s, -0.02 * s], null, [1.10, 0.92, 1.04]);

      // Sculpted curved raptor brow ridges hugging the skull above the eyes (NO flat planks!)
      addBrowRidge(head, {
        scale: s, mat: opts.crestMat || skin,
        xInner: 0.05, xMid: 0.22, xOut: 0.33,
        yInner: 0.17, yPeak: 0.25, yBack: 0.22,
        zFront: 0.35, zMid: 0.28, zBack: 0.04,
        rStart: 0.052, rEnd: 0.026
      });

      // Proportioned savage curved hooked raptor upper beak (fixed outward normals!)
      const bLen = (opts.beakLen || 0.92) * s;
      const hookBeak = cachedGeo(`hook_beak3_${bLen.toFixed(2)}`, () =>
        buildTaperTube([
          [0, 0.07 * s, 0.25 * s],
          [0, 0.04 * s, 0.25 * s + 0.26 * bLen],
          [0, -0.10 * s, 0.25 * s + 0.44 * bLen],
          [0, -0.22 * s, 0.25 * s + 0.38 * bLen]
        ], 0.145 * s, 0.016 * s, 7, 8, { squashY: 1.24 }));
      add(head, hookBeak, beakMat);

      const jaw = grp('jaw');
      jaw.position.set(0, -0.07 * s, 0.24 * s);
      add(jaw, G.cone(0.105 * s, 0.32 * bLen, 6), beakMat, [0, -0.03 * s, 0.14 * bLen], [1.55, 0, 0]);
      head.add(jaw);

      for (const sx of [-1, 1]) {
        addDetailedEye(head, 0.092 * s, eyeM, [sx * 0.20 * s, 0.125 * s, 0.245 * s], { slit: true, side: sx, rotY: sx * 0.26, hoodMat: skin });
        add(head, G.featherBlade(), opts.crestMat || skin, [sx * 0.35 * s, 0.02 * s, 0.05 * s], [-0.15, sx * 0.45, -sx * 1.48], [0.50 * s, 0.42 * s, 0.42 * s]);
        if (opts.earTufts) {
          add(head, G.featherBlade(), opts.crestMat || skin, [sx * 0.27 * s, 0.26 * s, -0.06 * s], [-1.08, sx * 0.42, -sx * 0.88], [0.64 * s, 0.62 * s, 0.50 * s]);
          add(head, G.featherBlade(), skin, [sx * 0.31 * s, 0.20 * s, -0.12 * s], [-1.22, sx * 0.52, -sx * 1.05], [0.52 * s, 0.50 * s, 0.42 * s]);
        }
      }
      if (opts.crest) {
        for (let i = 0; i < 5; i++) {
          add(head, G.featherBlade(), opts.crestMat || beakMat, [0, 0.36 * s - i * 0.04 * s, (0.10 - i * 0.12) * s], [-0.72 - i * 0.16, Math.PI / 2, 0], [0.44 * s, 0.46 * s, 0.42 * s]);
        }
      }
      return { head, jaw };
    }

    /* ========================================================================
       PASS 5 SCULPTED PLANAR HUMANOID CRANIUM, JAW, NOSE, HAIR & BEARD HELPERS
       Replaces round cartoon balls across ALL ~220+ humanoid models with
       real brow structure, recessed eye sockets, cheekbones, hollow temples,
       chiseled jawlines, sculpted noses, stern mouths, and directional hair!
       ======================================================================== */
    function inferFaceProfile(cfg) {
      if (cfg.faceStyle) return cfg.faceStyle;
      const n = (cfg.name || '').toLowerCase();
      if (/mummy/.test(n)) return 'mummy';
      if (/vampire/.test(n)) return 'vampire';
      if (/wight|zombie|ghoul|ghast|revenant|banshee|wraith|bodak|allip/.test(n)) return 'undead';
      if (/pixie|sprite/.test(n)) return 'fey_soft';
      if (/drider|drow|eladrin|dryad|elf|medusa/.test(n)) return 'elf';
      if (/goblin|hobgoblin|nilbog/.test(n)) return 'goblin';
      if (/ogre|hill giant|troll|ettin|cyclops|bugbear|oni|grimlock|ogrillon/.test(n)) return 'brute';
      if (/giant|empyrean/.test(n)) return 'giant';
      if (/azer|duergar|dwarf/.test(n)) return 'dwarf';
      if (/marilith|succubus|incubus|balor|cambion|erinyes|devil|demon|hag|quasit|manes|fiend|rakshasa|yugoloth|glabrezu|vrock|hezrou|nalfeshnee/.test(n) || cfg.horns) return 'fiend';
      if (cfg.tusks) return 'brute';
      if (cfg.ears === 'pointed') return 'elf';
      return 'human';
    }

    // Vertex-sculpted planar anatomical cranium with baked orbital/temple/cheek AO (lean 12x9 cached mesh per species!)
    function buildHumanoidSkullGeo(style) {
      const geo = new THREE.SphereGeometry(0.27, 12, 9);
      const pos = geo.attributes.position;
      const colors = new Float32Array(pos.count * 3);
      const isBrute = style === 'brute';
      const isElf = style === 'elf' || style === 'vampire' || style === 'fey_soft';
      const isUndead = style === 'undead' || style === 'mummy';
      const isFiend = style === 'fiend';
      const isGoblin = style === 'goblin';
      const isDwarf = style === 'dwarf';
      const isGiant = style === 'giant';

      const wMul = isBrute ? 1.04 : (isDwarf ? 1.02 : (isElf ? 0.80 : (isUndead ? 0.82 : (isFiend ? 0.85 : (isGoblin ? 0.90 : 0.87)))));
      const hMul = isBrute ? 1.06 : (isDwarf ? 1.04 : (isGiant ? 1.18 : (isElf ? 1.18 : (isUndead ? 1.16 : (isGoblin ? 1.08 : 1.14)))));
      const dMul = isBrute ? 1.06 : (isGoblin ? 1.05 : 1.00);
      const browBoost = isBrute ? 0.056 : (isGoblin ? 0.048 : (isDwarf ? 0.044 : (isFiend ? 0.040 : (isGiant ? 0.038 : (isUndead ? 0.036 : 0.028)))));
      const cheekHollow = isUndead ? 0.054 : (isElf ? 0.034 : (isFiend ? 0.038 : (isGiant ? 0.030 : (isBrute ? 0.018 : 0.024))));
      const cheekBoost = isElf ? 0.036 : (isUndead ? 0.038 : (isFiend ? 0.034 : (isGoblin ? 0.042 : (isBrute ? 0.038 : 0.026))));

      for (let i = 0; i < pos.count; i++) {
        let x = pos.getX(i) * wMul;
        let y = pos.getY(i) * hMul;
        let z = pos.getZ(i) * dMul;
        let ao = 1.0;

        // Taper lower half toward jaw so skull NEVER looks like a round cartoon ball!
        if (y < 0.02) {
          const lowT = Math.min(1, (-y + 0.02) / 0.28);
          x *= 1.0 - lowT * (isBrute ? 0.14 : (isDwarf ? 0.12 : 0.26));
          if (z > 0) z *= 1.0 - lowT * 0.06;
        }
        // Planar sides & slightly flattened angular forehead
        if (Math.abs(x) > 0.15) x = Math.sign(x) * (0.15 + (Math.abs(x) - 0.15) * 0.78);
        if (z > 0.14 && y > 0.10) z -= (y - 0.10) * (isBrute ? 0.28 : 0.14);

        // Hollowed temples on upper-outer sides (|x| ~ 0.18, y ~ 0.08..0.18, z ~ 0.06)
        const dTemp = Math.hypot((Math.abs(x) - 0.18) / 0.08, (y - 0.11) / 0.09, (z - 0.07) / 0.10);
        if (dTemp < 1.0) {
          const t = (1 - dTemp) * (1 - dTemp);
          x -= Math.sign(x) * t * 0.026;
          ao -= t * 0.16;
        }

        // Deep concave recessed EYE ORBITS sculpted directly into the front cranium!
        if (z > 0.08) {
          const dEye = Math.hypot((Math.abs(x) - 0.092) / 0.068, (y - 0.032) / 0.056);
          if (dEye < 1.0) {
            const t = (1 - dEye) * (1 - dEye);
            z -= t * (isUndead ? 0.078 : 0.058);
            ao -= t * (isUndead ? 0.56 : 0.44);
          }
        }

        // Pronounced angled SUPRAORBITAL BROW RIDGE overhanging the sockets!
        if (z > 0.10) {
          const browY = 0.088 + Math.abs(x) * (isFiend || isGoblin ? 0.16 : 0.08);
          const dBrow = Math.hypot((Math.abs(x) - 0.09) / 0.11, (y - browY) / 0.044);
          if (dBrow < 1.0) {
            const t = 1 - dBrow;
            z += t * browBoost;
            y += t * 0.010;
          }
          // Subtle under-brow shadow crease
          if (y < browY && y > browY - 0.045 && Math.abs(x) < 0.17) ao -= 0.14;
        }

        // Defined ZYGOMATIC CHEEKBONES + sunken sub-malar cheek hollows!
        if (z > 0.04) {
          const dCheek = Math.hypot((Math.abs(x) - 0.132) / 0.065, (y + 0.022) / 0.048);
          if (dCheek < 1.0) {
            const t = 1 - dCheek;
            x += Math.sign(x) * t * cheekBoost;
            z += t * (cheekBoost * 0.65);
          }
          const dHol = Math.hypot((Math.abs(x) - 0.118) / 0.062, (y + 0.095) / 0.062);
          if (dHol < 1.0) {
            const t = (1 - dHol) * (1 - dHol);
            x -= Math.sign(x) * t * cheekHollow;
            z -= t * (cheekHollow * 0.55);
            ao -= t * (isUndead ? 0.34 : 0.22);
          }
        }

        // Sculpted maxilla / upper lip shelf
        if (z > 0.12 && y < -0.05 && y > -0.15 && Math.abs(x) < 0.085) {
          z += 0.018;
        }

        pos.setXYZ(i, x, y + 0.135, z);
        const shade = Math.max(0.36, Math.min(1.04, ao + (y > 0.12 ? 0.04 : (y < -0.12 ? -0.10 : 0))));
        colors[i * 3] = shade; colors[i * 3 + 1] = shade * 0.98; colors[i * 3 + 2] = shade * 0.96;
      }
      geo.setAttribute('color', new THREE.BufferAttribute(colors, 3));
      geo.computeVertexNormals();
      normalizeIsometricUVs(geo, 1.4);
      return geo;
    }

    // Vertex-sculpted sleek angular lower jaw with chiseled tapered chin (recessed cleanly under lips — NO bulbous chin ball!)
    function buildHumanoidJawGeo(style) {
      const geo = new THREE.SphereGeometry(0.142, 8, 6);
      const pos = geo.attributes.position;
      const colors = new Float32Array(pos.count * 3);
      const isBrute = style === 'brute';
      const isElf = style === 'elf' || style === 'vampire' || style === 'fey_soft';
      const isUndead = style === 'undead' || style === 'mummy';
      const isDwarf = style === 'dwarf' || style === 'giant';
      const isFiend = style === 'fiend' || style === 'goblin';

      for (let i = 0; i < pos.count; i++) {
        let x = pos.getX(i) * (isBrute ? 1.12 : (isDwarf ? 0.98 : (isElf ? 0.74 : (isUndead ? 0.76 : 0.86))));
        let y = pos.getY(i) * (isBrute ? 0.86 : (isElf ? 0.72 : 0.78));
        let z = pos.getZ(i) * (isBrute ? 1.12 : (isFiend ? 0.96 : 0.92));

        // Taper smoothly toward a chiseled chin flush with the mouth plane (NEVER poking out as a separate round ball!)
        if (z > 0) {
          const ft = Math.min(1, z / 0.14);
          x *= 1.0 - ft * (isBrute ? 0.16 : (isDwarf ? 0.24 : (isElf || isFiend ? 0.48 : 0.36)));
          if (y < -0.02) z += ft * (isBrute ? 0.024 : 0.010);
        }
        // Crisp planar underside & jaw side angles
        if (y < -0.075) y = -0.075 + (y + 0.075) * 0.38;
        if (Math.abs(x) > 0.095 && z < 0.04) x = Math.sign(x) * (0.095 + (Math.abs(x) - 0.095) * 0.56);

        pos.setXYZ(i, x, y - 0.036, z + (isBrute ? 0.072 : 0.046));
        const shade = Math.max(0.58, Math.min(1.0, 0.88 + y * 0.9 - (z < 0 ? 0.12 : 0)));
        colors[i * 3] = shade; colors[i * 3 + 1] = shade * 0.98; colors[i * 3 + 2] = shade * 0.96;
      }
      geo.setAttribute('color', new THREE.BufferAttribute(colors, 3));
      geo.computeVertexNormals();
      normalizeIsometricUVs(geo, 1.4);
      return geo;
    }

    // Sculpted 3D nose bridge + tip + nostril wings (lean 4x4 tube, NOT a bump or cone!)
    function buildNoseGeo(style) {
      const isBroad = style === 'brute' || style === 'dwarf';
      const isHooked = style === 'goblin';
      const isSunken = style === 'undead' || style === 'mummy';
      const wTop = isBroad ? 0.028 : 0.018;
      const wTip = isBroad ? 0.048 : (isSunken ? 0.022 : 0.028);
      const len = isHooked ? 0.15 : (isSunken ? 0.085 : 0.118);
      const jut = isHooked ? 0.082 : (isBroad ? 0.062 : (isSunken ? 0.032 : 0.056));
      const pts = [
        [0, len * 0.55, 0],
        [0, len * 0.12, jut * (isHooked ? 0.86 : 0.58)],
        [0, -len * 0.36, jut],
        [0, -len * 0.52, jut * (isHooked ? 0.54 : 0.42)]
      ];
      return paintVerts(buildTaperTube(pts, wTop, wTip, 4, 4, { squashY: isBroad ? 0.72 : 0.82 }), { top: 0xffffff, bot: 0x625a58, inPlace: true });
    }

    /* ---- HIGH-CRAFT SCULPTED HUMANOID / SKULL / ILLITHID / HELMED HEAD ---- */
    function makeHumanoidHead(opts = {}) {
      const head = grp(opts.name || 'head');
      const s = opts.scale || 1;
      const skin = opts.skinMat;
      const accent = opts.accentMat || skin;
      const style = opts.faceStyle || 'human';
      const eyeM = opts.eyeMat || mat(0xffe088, { emissive: 0xffaa22, emissiveIntensity: 0.78, rough: 0.12, tex: 'none' });
      const skinC = skin && skin.color ? skin.color : null;
      const skinLuma = skinC ? (skinC.r * 0.3 + skinC.g * 0.59 + skinC.b * 0.11) : 0.5;
      const darkSkin = skinLuma < 0.36;
      const lipHex = opts.lipColor !== undefined ? opts.lipColor
        : (style === 'vampire' ? 0x4a1622 : (style === 'undead' || style === 'mummy' ? 0x36302c : (style === 'brute' || style === 'goblin' ? 0x3e3226 : (darkSkin ? 0x261a28 : 0x6e443e))));
      const lipM = opts.lipMat || mat(lipHex, { rough: 0.56, tex: 'skinSmooth' });

      // Species-proportioned visible muscular neck bridging cleanly down into torso trapezius!
      const neckMul = style === 'brute' ? 1.36 : (style === 'giant' || style === 'dwarf' ? 1.22 : (style === 'elf' || style === 'vampire' || style === 'fey_soft' ? 0.82 : 1.02));
      add(head, G.cyl(0.115 * s * neckMul, 0.152 * s * neckMul, 0.36 * s, 8), skin, [0, -0.19 * s, -0.025 * s]);

      if (opts.skull) {
        // Upgraded menacing sculpted skull (Lich, Death Knight, Skeleton, Death Cultist, Bone Devil!)
        const skGeo = cachedGeo('hd_skull_undead5', () => buildHumanoidSkullGeo('undead'));
        add(head, skGeo, skin, [0, 0, 0], null, [s, s, s]);
        addBrowRidge(head, { scale: s, mat: skin, xInner: 0.035, xMid: 0.115, xOut: 0.195, yInner: 0.20, yPeak: 0.24, yBack: 0.19, zFront: 0.26, zMid: 0.23, zBack: 0.08, rStart: 0.034, rEnd: 0.018 });
        for (const sx of [-1, 1]) {
          add(head, G.sphere(0.072 * s, 7, 5), sharedSocketMat, [sx * 0.095 * s, 0.155 * s, 0.205 * s], null, [1.08, 0.88, 0.72]);
          add(head, G.sphere(0.032 * s, 6, 5), eyeM, [sx * 0.095 * s, 0.155 * s, 0.245 * s]);
        }
        // Dark hollow nasal cavity + sculpted upper skeletal teeth
        add(head, G.cone(0.034 * s, 0.085 * s, 3), sharedSocketMat, [0, 0.075 * s, 0.255 * s]);
        addToothRow(head, { upper: true, mode: 'arch', count: 6, width: 0.18 * s, zFront: 0.235 * s, zCurve: 0.04 * s, gumY: -0.005 * s, len: 0.056 * s, radius: 0.015 * s, toothMat: skin });
        const jaw = grp('jaw');
        jaw.position.set(0, -0.055 * s, 0.035 * s);
        const skJaw = cachedGeo('hd_jaw_undead5', () => buildHumanoidJawGeo('undead'));
        add(jaw, skJaw, skin, [0, 0, 0], null, [s, s, s]);
        addToothRow(jaw, { upper: false, mode: 'arch', count: 5, interlock: true, width: 0.16 * s, zFront: 0.195 * s, zCurve: 0.035 * s, gumY: 0.025 * s, len: 0.048 * s, radius: 0.014 * s, toothMat: skin });
        head.add(jaw);
        if (opts.crownMat) addCrown(head, opts.crownMat, s);
        if (opts.flameMat) {
          for (let i = 0; i < 6; i++) {
            const ang = (i / 6) * Math.PI * 2;
            add(head, G.featherBlade(), opts.flameMat, [Math.cos(ang) * 0.16 * s, 0.34 * s, Math.sin(ang) * 0.16 * s], [0, -ang, 0], [0.55 * s, 0.56 * s, 0.55 * s]);
          }
        }
        return { head, jaw };
      }

      if (opts.tentacleFace) {
        // ICONIC MIND FLAYER: Glossy wet bulbous cephalopod cranium + heavy curved brow + sunken pale glowing eyes + 4 sinuous sucker tentacles!
        const wetSkin = mat(skin.color.getHex(), { rough: 0.16, metal: 0.08, tex: 'skinSmooth', bumpScale: 0.012 });
        add(head, G.sphere(0.29 * s, 11, 8), wetSkin, [0, 0.15 * s, 0.02 * s], null, [0.92, 1.10, 1.08]);
        add(head, G.sphere(0.32 * s, 11, 8), wetSkin, [0, 0.25 * s, -0.14 * s], [-0.28, 0, 0], [0.96, 1.05, 1.28]);
        addBrowRidge(head, { scale: s, mat: wetSkin, xInner: 0.045, xMid: 0.135, xOut: 0.225, yInner: 0.18, yPeak: 0.23, yBack: 0.18, zFront: 0.29, zMid: 0.25, zBack: 0.08, rStart: 0.040, rEnd: 0.020 });
        for (const sx of [-1, 1]) {
          addDetailedEye(head, 0.056 * s, eyeM, [sx * 0.115 * s, 0.145 * s, 0.245 * s], {
            predator: true, side: sx, rotY: sx * 0.22, scleraMat: eyeM, noPupil: true, hoodMat: wetSkin
          });
          add(head, G.cyl(0.035 * s, 0.055 * s, 0.22 * s, 6), wetSkin, [sx * 0.23 * s, 0.08 * s, 0.06 * s], [0.4, 0, -sx * 0.2]);
        }
        const jaw = grp('jaw');
        jaw.position.set(0, -0.04 * s, 0.12 * s);
        add(jaw, G.torus(0.11 * s, 0.045 * s, 6, 10), wetSkin, [0, 0, 0.12 * s]);
        head.add(jaw);

        const suckerBright = mat(0xf2c8ea, { rough: 0.20, tex: 'none' });
        const tentList = [];
        for (let i = 0; i < 4; i++) {
          const side = i - 1.5;
          const tLen = (Math.abs(side) > 1 ? 0.68 : 0.78) * s;
          const pts = [
            [0, 0, 0],
            [side * 0.07 * s, -tLen * 0.28, 0.14 * s],
            [side * 0.22 * s, -tLen * 0.60, 0.28 * s],
            [side * 0.10 * s, -tLen * 0.86, 0.18 * s],
            [side * 0.24 * s, -tLen * 1.02, 0.34 * s]
          ];
          const tRoot = makeCurvedTentacle(pts, 0.048 * s, 0.013 * s, wetSkin, {
            suckers: 4, suckerMat: suckerBright, radialSegs: 6, tubularSegs: 9, name: `faceTent_${i}`
          });
          tRoot.position.set(side * 0.08 * s, -0.04 * s, 0.23 * s);
          head.add(tRoot);
          tentList.push(tRoot);
        }
        if (opts.helm === 'crown') addCrown(head, accent, s * 1.08);
        return { head, jaw, faceTentacles: tentList };
      }

      // 1. SCULPTED ANGULAR PLANAR CRANIUM (baked eye orbits, brow shelf, cheekbones, hollow temples!)
      const skullGeo = cachedGeo(`hd_skull5_${style}`, () => buildHumanoidSkullGeo(style));
      add(head, skullGeo, skin, [0, 0, 0], null, [s, s, s]);

      // 2. BROW RIDGE, NOSE BRIDGE/TIP, EARS & STERN UPPER MOUTH (NO cartoon bumps, NO default smile!)
      if (!opts.faceless) {
        const heavyBrow = style === 'brute' || style === 'goblin' || style === 'dwarf' || style === 'giant';
        const sharpBrow = style === 'fiend' || style === 'vampire' || style === 'elf' || style === 'undead';
        addBrowRidge(head, {
          scale: s, mat: skin,
          xInner: 0.032, xMid: 0.112, xOut: 0.195,
          yInner: heavyBrow ? 0.205 : (sharpBrow ? 0.202 : 0.212),
          yPeak: heavyBrow ? 0.238 : (sharpBrow ? 0.242 : 0.236),
          yBack: 0.200,
          zFront: heavyBrow ? 0.275 : 0.252,
          zMid: heavyBrow ? 0.245 : 0.228,
          zBack: 0.08,
          rStart: heavyBrow ? 0.038 : 0.028,
          rEnd: heavyBrow ? 0.020 : 0.014
        });

        // Real sculpted 3D nose bridge + tip + shaded nostril underside!
        const noseGeo = cachedGeo(`hd_nose5_${style}`, () => buildNoseGeo(style));
        add(head, noseGeo, skin, [0, 0.115 * s, 0.228 * s], null, [s, s, s]);

        // Species-shaped ears (plain human/giant, curved pointed elf/fey, long swept goblin/orc!)
        const isGobEars = style === 'goblin' || style === 'brute';
        const isElfEars = opts.ears === 'pointed' || style === 'elf' || style === 'fey_soft';
        for (const sx of [-1, 1]) {
          if (isElfEars && style === 'goblin') {
            add(head, G.featherBlade(), skin, [sx * 0.23 * s, 0.145 * s, -0.02 * s], [-0.18, sx * 0.42, -sx * 1.38], [0.46 * s, 0.56 * s, 0.34 * s]);
          } else if (isElfEars) {
            add(head, G.featherBlade(), skin, [sx * 0.215 * s, 0.155 * s, -0.02 * s], [-0.32, sx * 0.45, -sx * 1.18], [0.34 * s, 0.44 * s, 0.28 * s]);
          } else if (!isGobEars && style !== 'mummy') {
            add(head, G.sphere(0.044 * s, 5, 4), skin, [sx * 0.225 * s, 0.12 * s, -0.02 * s], [0, sx * 0.18, 0], [0.38, 1.32, 0.72]);
          } else if (style === 'brute') {
            add(head, G.sphere(0.056 * s, 5, 4), skin, [sx * 0.265 * s, 0.12 * s, -0.02 * s], [0, sx * 0.25, -sx * 0.2], [0.48, 1.15, 0.76]);
          }
        }

        // Stern neutral-to-menacing upper mouth line + dark oral shadow seam (NO smile!)
        const mW = style === 'brute' || style === 'goblin' ? 0.145 : (style === 'fey_soft' ? 0.088 : 0.112);
        add(head, G.box(mW * s, 0.018 * s, 0.036 * s), lipM, [0, 0.004 * s, 0.232 * s]);
        add(head, G.box((mW * 0.94) * s, 0.012 * s, 0.030 * s), sharedSocketMat, [0, -0.010 * s, 0.230 * s]);

        // Fangs / exposed teeth per species (Vampire, Fiend, Goblin, Drow/Drider, Undead!)
        if (style === 'vampire' || style === 'fiend' || style === 'goblin') {
          for (const sx of [-1, 1]) {
            add(head, G.cone(0.014 * s, 0.058 * s, 4), sharedToothMat, [sx * 0.040 * s, -0.024 * s, 0.238 * s], [Math.PI + 0.12, 0, 0]);
          }
        } else if (style === 'undead' || style === 'mummy') {
          addToothRow(head, { upper: true, mode: 'arch', count: 5, width: 0.13 * s, zFront: 0.236 * s, zCurve: 0.02 * s, gumY: -0.002 * s, len: 0.038 * s, radius: 0.012 * s, toothMat: sharedToothMat });
        }
      }

      // 3. SCULPTED ARTICULATED ANGULAR LOWER JAW & CHIN (rest rotation 0,0,0 -> +X opens downward!)
      const jaw = grp('jaw');
      jaw.position.set(0, -0.048 * s, 0.028 * s);
      const jawGeo = cachedGeo(`hd_jaw6_${style}`, () => buildHumanoidJawGeo(style));
      add(jaw, jawGeo, skin, [0, 0, 0], null, [s, s, s]);
      if (!opts.faceless) {
        const lW = style === 'brute' || style === 'goblin' ? 0.124 : (style === 'fey_soft' ? 0.074 : 0.094);
        add(jaw, G.box(lW * s, 0.017 * s, 0.034 * s), lipM, [0, 0.024 * s, (style === 'brute' ? 0.196 : 0.172) * s]);
      }
      head.add(jaw);

      // 4. SEATED RECESSED EYES UNDER BROW RIDGE (predator/slit/glowing for threats; soft seated for fey_soft — ZERO googly whites!)
      const isThreatEye = style !== 'fey_soft';
      const isSlitEye = !!opts.slitEyes || style === 'fiend' || style === 'goblin' || style === 'vampire';
      const isGlowHollow = style === 'undead' || style === 'mummy';
      const eyeR = (style === 'fey_soft' ? 0.048 : (style === 'brute' || style === 'giant' ? 0.044 : 0.046)) * s;
      const eyeZ = (isGlowHollow ? 0.195 : 0.208) * s;
      const eyeX = (style === 'brute' ? 0.104 : (style === 'elf' || style === 'vampire' ? 0.088 : 0.094)) * s;

      if (opts.cyclops) {
        addDetailedEye(head, 0.112 * s, eyeM, [0, 0.162 * s, 0.222 * s], { predator: true, slit: false, hoodMat: skin });
      } else if (!opts.faceless) {
        for (const sx of [-1, 1]) {
          addDetailedEye(head, eyeR, eyeM, [sx * eyeX, 0.162 * s, eyeZ], {
            predator: isThreatEye,
            slit: isSlitEye,
            noPupil: isGlowHollow,
            scleraMat: isGlowHollow ? sharedSocketMat : undefined,
            side: sx,
            rotY: sx * 0.18,
            hoodMat: skin,
            lean: false
          });
        }
      }

      // Mummy facial linen cross-bandages framing the sunken glowing eyes!
      if (style === 'mummy') {
        const wrapM = mat(0xbfa980, { rough: 0.94, tex: 'skinWrapped' });
        add(head, G.torus(0.245 * s, 0.032 * s, 5, 12), wrapM, [0, 0.235 * s, 0.01 * s], [Math.PI / 2 + 0.12, 0, 0.10]);
        add(head, G.torus(0.225 * s, 0.028 * s, 5, 12), wrapM, [0, 0.035 * s, 0.02 * s], [Math.PI / 2 - 0.10, 0, -0.14]);
      }

      if (opts.tusks) {
        const tm = mat(0xf0e6ce, { rough: 0.28, tex: 'bone' });
        for (const sx of [-1, 1]) addCurvedHorn(jaw, 'nasal', 0.22 * s, 0.038 * s, tm, [sx * 0.095 * s, 0.018 * s, 0.19 * s], sx);
      }

      // 5. MULTI-LAYERED SCULPTED BEARD & MUSTACHE MASS (lean geometry, replaces smooth cone beard!)
      if (opts.beardMat) {
        for (const sx of [-1, 1]) {
          add(head, buildTaperTube([[0, 0.014 * s, 0.235 * s], [sx * 0.07 * s, 0.004 * s, 0.225 * s], [sx * 0.13 * s, -0.052 * s, 0.185 * s]], 0.028 * s, 0.012 * s, 4, 4), opts.beardMat);
          add(jaw, buildTaperTube([[sx * 0.105 * s, 0.02 * s, 0.11 * s], [sx * 0.115 * s, -0.14 * s, 0.13 * s], [sx * 0.07 * s, -0.32 * s, 0.11 * s]], 0.062 * s, 0.020 * s, 4, 4), opts.beardMat);
        }
        add(jaw, buildTaperTube([[0, 0.00 * s, 0.16 * s], [0, -0.17 * s, 0.18 * s], [0, -0.42 * s, 0.14 * s]], 0.088 * s, 0.022 * s, 5, 5), opts.beardMat);
      }

      // 6. DIRECTIONAL LAYERED HAIR STRANDS / LOCKS (lifted cleanly proud of forehead — ZERO z-fighting or skin poke-through!)
      if (opts.hairMat) {
        const longLocks = !!opts.sharpHair || style === 'elf' || style === 'fiend' || style === 'fey_soft';
        const wildLocks = style === 'brute' || style === 'giant';
        const aristo = style === 'vampire' || (!longLocks && !wildLocks);
        // Contoured hair crown seated cleanly proud (+0.028*s) above skull dome so forehead NEVER clips!
        add(head, G.sphere(0.278 * s, 8, 6), opts.hairMat, [0, 0.248 * s, -0.044 * s], null, [1.02, 0.88, 1.10]);
        if (aristo) {
          add(head, G.cone(0.052 * s, 0.10 * s, 4), opts.hairMat, [0, 0.278 * s, 0.228 * s], [Math.PI - 0.36, 0, 0]);
        }
        const lockCount = 5;
        for (let i = 0; i < lockCount; i++) {
          const u = (i / (lockCount - 1)) - 0.5;
          const dropY = longLocks ? -0.34 : (wildLocks ? -0.18 : -0.11);
          const flareX = u * (longLocks ? 0.48 : (wildLocks ? 0.52 : 0.40));
          const flareZ = -0.06 - (1 - Math.abs(u) * 1.4) * 0.18;
          const lockPts = [
            [u * 0.32 * s, 0.30 * s, -0.04 * s],
            [flareX * s, (0.08 + (wildLocks ? (i % 2) * 0.04 : 0)) * s, (flareZ - 0.08) * s],
            [(flareX * 1.08) * s, dropY * s, (flareZ - (longLocks ? 0.16 : 0.10)) * s]
          ];
          add(head, buildTaperTube(lockPts, (wildLocks ? 0.092 : 0.078) * s, 0.018 * s, 4, 4), opts.hairMat);
        }
      } else if (!opts.helm && (style === 'undead' || style === 'fiend' || style === 'brute' || style === 'giant')) {
        // Subtle sculpted cranial ridge / battle scar on bald threats so the crown isn't a featureless ball!
        const ridgeM = mat(skinC ? skinC.clone().multiplyScalar(0.76).getHex() : 0x44403c, { rough: 0.78, tex: 'skinSmooth' });
        add(head, buildTaperTube([[0, 0.29 * s, 0.17 * s], [0, 0.41 * s, 0.01 * s], [0, 0.33 * s, -0.18 * s]], 0.020 * s, 0.010 * s, 4, 4), ridgeM);
      }
      if (opts.helm === 'knight') {
        const helmGeo = cachedGeo('knight_sallet4', () => paintVerts(buildLathe([
          [0.34, -0.18], [0.32, 0.04], [0.33, 0.22], [0.28, 0.36], [0.14, 0.44], [0.01, 0.46]
        ], 12), { top: 0xffffff, bot: 0xb0b4bc, inPlace: true }));
        add(head, helmGeo, accent, [0, 0.04 * s, 0], null, [s, s, s * 1.08]);
        // Sculpted front-facing pointed visor face-plate + dark T-visor ocular slit + gilded brow trim (unmistakable front facing!)
        const visorPlate = cachedGeo('knight_visor_plate4', () => buildExtrude([
          [-0.22, -0.18], [-0.25, 0.16], [0, 0.22], [0.25, 0.16], [0.22, -0.18], [0, -0.24]
        ], 0.10, 0.02));
        add(head, visorPlate, accent, [0, 0.06 * s, 0.24 * s], [0.08, 0, 0], [s, s, s]);
        const visorSlitM = mat(0x0a0c12, { rough: 0.2, metal: 0.1, tex: 'none' });
        add(head, G.box(0.36 * s, 0.046 * s, 0.09 * s), visorSlitM, [0, 0.14 * s, 0.30 * s]);
        add(head, G.box(0.055 * s, 0.18 * s, 0.09 * s), visorSlitM, [0, 0.05 * s, 0.30 * s]);
        // Subtle eye-glint inside the visor + gilded brow-bar
        add(head, G.box(0.40 * s, 0.032 * s, 0.12 * s), opts.trimMat || accent, [0, 0.19 * s, 0.30 * s]);
        add(head, G.box(0.055 * s, 0.34 * s, 0.56 * s), accent, [0, 0.34 * s, -0.02 * s]);
        if (opts.plumeMat) {
          for (let i = 0; i < 5; i++) {
            add(head, G.featherBlade(), opts.plumeMat, [0, 0.46 * s - i * 0.05 * s, (0.12 - i * 0.12) * s], [-0.45 - i * 0.22, Math.PI / 2, 0], [0.42 * s, 0.46 * s, 0.42 * s]);
          }
        }
      } else if (opts.helm === 'horned') {
        add(head, G.sphere(0.31 * s, 10, 7), accent, [0, 0.18 * s, 0], null, [1.04, 0.86, 1.04]);
        add(head, G.torus(0.31 * s, 0.035 * s, 5, 14), accent, [0, 0.18 * s, 0], [Math.PI / 2, 0, 0]);
        for (const sx of [-1, 1]) addCurvedHorn(head, 'bull', 0.52 * s, 0.065 * s, opts.hornMat || mat(0xd8cbb0, { tex: 'bone' }), [sx * 0.26 * s, 0.24 * s, 0.02 * s], sx);
      } else if (opts.helm === 'hood') {
        // SNUG OPEN-FRONT DRAPED COWL (drapes right down over brow & temples while leaving Cultist eyes/nose/mouth clearly visible!)
        const hoodWall = G.cyl(0.31 * s, 0.36 * s, 0.46 * s, 10, 1, true, Math.PI * 0.34, Math.PI * 1.32);
        add(head, hoodWall, accent, [0, 0.10 * s, -0.04 * s], [-0.14, 0, 0]);
        add(head, G.cone(0.33 * s, 0.40 * s, 8), accent, [0, 0.34 * s, -0.06 * s], [-0.48, 0, 0], [1.02, 1.0, 1.15]);
        add(head, G.torus(0.285 * s, 0.038 * s, 5, 12, Math.PI * 1.32), accent, [0, 0.22 * s, 0.12 * s], [0.24, 0, -Math.PI * 0.16]);
      } else if (opts.helm === 'wizardHat') {
        add(head, G.torus(0.42 * s, 0.14 * s, 6, 14), accent, [0, 0.30 * s, 0], [Math.PI / 2, 0, 0], [1, 1, 0.22]);
        const tip = cachedGeo('wiz_cone3', () => buildTaperTube([[0, 0.30, 0], [0.04, 0.62, -0.06], [0.16, 0.88, -0.22], [0.28, 0.96, -0.34]], 0.28, 0.02, 8, 8));
        add(head, tip, accent, [0, 0, 0], null, [s, s, s]);
      } else if (opts.helm === 'tricorn') {
        add(head, G.cyl(0.48 * s, 0.50 * s, 0.09 * s, 3), accent, [0, 0.35 * s, 0], [0, Math.PI / 3, 0]);
        add(head, G.sphere(0.28 * s, 9, 7), accent, [0, 0.36 * s, 0], null, [1, 0.72, 1]);
        if (opts.plumeMat) add(head, G.featherBlade(), opts.plumeMat, [0.22 * s, 0.42 * s, -0.06 * s], [-0.4, 0.2, -0.5], [0.45 * s, 0.55 * s, 0.45 * s]);
      } else if (opts.helm === 'mitre') {
        const mt = cachedGeo('mitre_sculpt2', () => buildExtrude([[-0.26, 0], [-0.28, 0.34], [0, 0.68], [0.28, 0.34], [0.26, 0]], 0.22, 0.03));
        add(head, mt, accent, [0, 0.26 * s, 0], null, [s, s, s]);
      } else if (opts.helm === 'turban') {
        add(head, G.torus(0.28 * s, 0.12 * s, 7, 14), accent, [0, 0.28 * s, 0], [Math.PI / 2 + 0.1, 0, 0]);
        add(head, G.sphere(0.32 * s, 10, 7), accent, [0, 0.32 * s, 0], null, [1.05, 0.78, 1.05]);
        add(head, G.oct(0.095 * s, 0), eyeM, [0, 0.34 * s, 0.36 * s]);
      } else if (opts.helm === 'bandana') {
        add(head, G.torus(0.28 * s, 0.075 * s, 6, 12), accent, [0, 0.24 * s, 0], [Math.PI / 2, 0, 0]);
      } else if (opts.helm === 'crown') {
        addCrown(head, accent, s);
      }

      if (opts.horns) {
        const hm = opts.hornMat || mat(0x2a1a16, { rough: 0.38, tex: 'bone' });
        for (const sx of [-1, 1]) addCurvedHorn(head, 'swept', 0.52 * s * (opts.hornScale || 1), 0.068 * s, hm, [sx * 0.20 * s, 0.32 * s, -0.02 * s], sx);
      }
      if (opts.haloMat) {
        add(head, G.torus(0.45 * s, 0.038 * s, 6, 18), opts.haloMat, [0, 0.56 * s, -0.06 * s], [Math.PI * 0.42, 0, 0]);
      }
      if (opts.snakeHair) {
        const sm = opts.snakeMat || mat(0x3a6b35, { rough: 0.40, tex: 'scalesFine' });
        for (let i = 0; i < 8; i++) {
          const ang = (i / 8) * Math.PI * 2;
          const sg = grp('snake_' + i);
          sg.position.set(Math.cos(ang) * 0.22 * s, 0.30 * s, Math.sin(ang) * 0.22 * s);
          const bodyT = buildTaperTube([[0, 0, 0], [Math.cos(ang) * 0.18 * s, 0.24 * s, Math.sin(ang) * 0.18 * s], [Math.cos(ang) * 0.34 * s, 0.38 * s, Math.sin(ang) * 0.34 * s + 0.12 * s]], 0.042 * s, 0.022 * s, 5, 6);
          add(sg, bodyT, sm);
          add(sg, G.cone(0.048 * s, 0.12 * s, 5), sm, [Math.cos(ang) * 0.34 * s, 0.38 * s, Math.sin(ang) * 0.34 * s + 0.16 * s], [1.2, 0, 0]);
          head.add(sg);
        }
      }

      return { head, jaw };
    }

    function addCrown(parent, crownMat, s = 1) {
      add(parent, G.torus(0.255 * s, 0.038 * s, 5, 14), crownMat, [0, 0.305 * s, -0.01 * s], [Math.PI / 2, 0, 0]);
      for (let i = 0; i < 7; i++) {
        const ang = (i / 7) * Math.PI * 2;
        add(parent, G.featherBlade(), crownMat, [Math.cos(ang) * 0.245 * s, 0.315 * s, Math.sin(ang) * 0.245 * s - 0.01 * s], [0, -ang, 0], [0.26 * s, (i === 0 ? 0.25 : 0.17) * s, 0.26 * s]);
      }
    }

    /* ---- HIGH-CRAFT SCULPTED WEAPONS ---- */
    function makeWeapon(type, bladeMat, gripMat, scale = 1) {
      const w = grp('weapon_' + type);
      const s = scale;
      const bm = bladeMat || mat(0xc6ced8, { metal: 0.86, rough: 0.22, tex: 'metal' });
      const gm = gripMat || mat(0x52341c, { rough: 0.72, tex: 'wood' });

      switch (type) {
        case 'sword':
        case 'longsword': {
          add(w, G.cyl(0.028 * s, 0.032 * s, 0.28 * s, 7), gm, [0, 0, 0]);
          add(w, G.sphere(0.052 * s, 6, 5), gm, [0, -0.15 * s, 0]);
          const guard = cachedGeo('sw2_guard', () => buildExtrude([[-0.18, -0.02], [0, 0.03], [0.18, -0.02], [0.15, 0.04], [0, 0.07], [-0.15, 0.04]], 0.036, 0.008));
          add(w, guard, gm, [0, 0.14 * s, 0], null, [s, s, s]);
          const blade = cachedGeo('sw2_blade', () => buildExtrude([[-0.048, 0], [0.048, 0], [0.036, 0.86], [0, 1.04], [-0.036, 0.86]], 0.016, 0.008));
          add(w, blade, bm, [0, 0.16 * s, 0], null, [s, s, s]);
          break;
        }
        case 'greatsword': {
          add(w, G.cyl(0.036 * s, 0.040 * s, 0.40 * s, 7), gm, [0, 0, 0]);
          add(w, G.oct(0.072 * s, 0), gm, [0, -0.22 * s, 0]);
          const guard = cachedGeo('gsw2_guard', () => buildExtrude([[-0.28, -0.04], [0, 0.04], [0.28, -0.04], [0.24, 0.05], [0, 0.09], [-0.24, 0.05]], 0.05, 0.01));
          add(w, guard, gm, [0, 0.20 * s, 0], null, [s, s, s]);
          const blade = cachedGeo('gsw2_blade', () => buildExtrude([[-0.072, 0], [0.072, 0], [0.052, 1.32], [0, 1.58], [-0.052, 1.32]], 0.022, 0.01));
          add(w, blade, bm, [0, 0.22 * s, 0], null, [s, s, s]);
          break;
        }
        case 'scimitar': {
          add(w, G.cyl(0.028 * s, 0.030 * s, 0.26 * s, 7), gm, [0, 0, 0]);
          add(w, G.torus(0.07 * s, 0.02 * s, 5, 10), gm, [0, 0.13 * s, 0], [0, 0, 0.4]);
          const scim = cachedGeo('scim2_blade', () => buildExtrude([
            [-0.03, 0], [0.04, 0], [0.10, 0.35], [0.22, 0.72], [0.34, 0.98], [0.18, 0.94], [0.06, 0.65], [-0.01, 0.32]
          ], 0.014, 0.006));
          add(w, scim, bm, [0, 0.14 * s, 0], null, [s, s, s]);
          break;
        }
        case 'rapier':
          add(w, G.sphere(0.10 * s, 8, 6), gm, [0, 0.10 * s, 0], null, [1.0, 0.75, 1.0]);
          add(w, G.torus(0.09 * s, 0.015 * s, 5, 10), gm, [0, 0.02 * s, 0.05 * s]);
          add(w, G.cyl(0.010 * s, 0.026 * s, 1.08 * s, 6), bm, [0, 0.64 * s, 0]);
          break;
        case 'dagger': {
          add(w, G.cyl(0.022 * s, 0.024 * s, 0.18 * s, 6), gm, [0, 0, 0]);
          const dg = cachedGeo('dag2_blade', () => buildExtrude([[-0.038, 0], [0.038, 0], [0.024, 0.32], [0, 0.48], [-0.024, 0.32]], 0.012, 0.005));
          add(w, dg, bm, [0, 0.10 * s, 0], null, [s, s, s]);
          break;
        }
        case 'axe':
        case 'battleaxe': {
          add(w, G.cyl(0.030 * s, 0.034 * s, 1.08 * s, 7), gm, [0, 0.42 * s, 0]);
          const head = cachedGeo('axe2_head', () => buildExtrude([[0, 0.06], [0.16, 0.14], [0.36, 0.28], [0.40, 0], [0.34, -0.26], [0.14, -0.10], [0, -0.06]], 0.024, 0.008));
          add(w, head, bm, [0, 0.84 * s, 0], null, [s, s, s]);
          break;
        }
        case 'greataxe': {
          add(w, G.cyl(0.040 * s, 0.044 * s, 1.58 * s, 7), gm, [0, 0.64 * s, 0]);
          const dbl = cachedGeo('gaxe2_head', () => buildExtrude([
            [-0.48, 0.32], [-0.14, 0.14], [0, 0.24], [0.14, 0.14], [0.48, 0.32],
            [0.54, 0], [0.44, -0.34], [0.14, -0.14], [0, -0.18], [-0.14, -0.14], [-0.44, -0.34], [-0.54, 0]
          ], 0.032, 0.01));
          add(w, dbl, bm, [0, 1.24 * s, 0], null, [s, s, s]);
          break;
        }
        case 'spear':
        case 'pike': {
          const pLen = type === 'pike' ? 2.1 : 1.55;
          add(w, G.cyl(0.026 * s, 0.030 * s, pLen * s, 7), gm, [0, pLen * 0.42 * s, 0]);
          const tip = cachedGeo('spear2_tip', () => buildExtrude([[-0.06, 0], [0.06, 0], [0.04, 0.22], [0, 0.46], [-0.04, 0.22]], 0.018, 0.008));
          add(w, tip, bm, [0, pLen * 0.90 * s, 0], null, [s, s, s]);
          break;
        }
        case 'glaive':
        case 'halberd': {
          add(w, G.cyl(0.032 * s, 0.036 * s, 1.75 * s, 7), gm, [0, 0.72 * s, 0]);
          const gl = cachedGeo('glaive2_blade', () => buildExtrude([[-0.04, 0], [0.08, 0.06], [0.16, 0.48], [0.02, 0.72], [-0.04, 0.42]], 0.02, 0.006));
          add(w, gl, bm, [0, 1.48 * s, 0], null, [s, s, s]);
          if (type === 'halberd') add(w, G.cone(0.055 * s, 0.34 * s, 5), bm, [-0.14 * s, 1.66 * s, 0], [0, 0, 1.4]);
          break;
        }
        case 'trident':
        case 'pitchfork':
          add(w, G.cyl(0.030 * s, 0.034 * s, 1.62 * s, 7), gm, [0, 0.65 * s, 0]);
          add(w, G.torus(0.20 * s, 0.03 * s, 5, 11, Math.PI), bm, [0, 1.54 * s, 0], [0, 0, Math.PI]);
          for (const tx of [-0.20, 0, 0.20]) {
            add(w, G.cone(0.042 * s, (tx === 0 ? 0.54 : 0.42) * s, 5), bm, [tx * s, 1.74 * s, 0]);
          }
          break;
        case 'mace':
        case 'morningstar':
          add(w, G.cyl(0.030 * s, 0.035 * s, 0.86 * s, 7), gm, [0, 0.35 * s, 0]);
          add(w, G.ico(0.16 * s, 0), bm, [0, 0.88 * s, 0]);
          for (let i = 0; i < 6; i++) {
            const ang = (i / 6) * Math.PI * 2;
            add(w, G.cone(0.035 * s, (type === 'morningstar' ? 0.20 : 0.12) * s, 4), bm, [Math.cos(ang) * 0.18 * s, 0.88 * s, Math.sin(ang) * 0.18 * s], [0, 0, -Math.PI / 2]);
          }
          break;
        case 'warhammer':
        case 'maul': {
          const mLen = type === 'maul' ? 1.48 : 1.02;
          add(w, G.cyl(0.036 * s, 0.042 * s, mLen * s, 7), gm, [0, mLen * 0.44 * s, 0]);
          add(w, G.cyl((type === 'maul' ? 0.16 : 0.12) * s, (type === 'maul' ? 0.16 : 0.12) * s, (type === 'maul' ? 0.56 : 0.40) * s, 7), bm, [0, mLen * 0.90 * s, 0], [0, 0, Math.PI / 2]);
          break;
        }
        case 'flail':
          add(w, G.cyl(0.028 * s, 0.034 * s, 0.65 * s, 7), gm, [0, 0.25 * s, 0]);
          add(w, buildTaperTube([[0, 0.56 * s, 0], [0.12 * s, 0.50 * s, 0.14 * s], [0.24 * s, 0.36 * s, 0.26 * s]], 0.022 * s, 0.022 * s, 5, 6), bm);
          add(w, G.ico(0.15 * s, 0), bm, [0.24 * s, 0.36 * s, 0.26 * s]);
          break;
        case 'club':
        case 'greatclub': {
          const cMul = type === 'greatclub' ? 1.58 : 1.0;
          // Slimmer gnarled tapered club (reads unmistakably as a bludgeon, NOT a wide flat shield!)
          const cl = cachedGeo(`club5_${cMul}`, () => buildLathe([[0.024, 0], [0.032, 0.26], [0.058, 0.62], [0.095, 0.90], [0.072, 1.04], [0.01, 1.10]], 8, { pleats: 5, pleatAmp: 0.14 }));
          add(w, cl, gm, [0, 0, 0], null, [s * cMul, s * cMul, s * cMul]);
          break;
        }
        case 'whip': {
          const wh = cachedGeo('whip3_coil', () => buildTaperTube([
            [0, 0, 0], [0.08, 0.35, 0.15], [-0.10, 0.72, 0.32], [0.14, 1.08, 0.48], [0.04, 1.42, 0.68]
          ], 0.032, 0.008, 5, 10));
          add(w, wh, bm, [0, 0, 0], null, [s, s, s]);
          break;
        }
        case 'bow': {
          const bowCurve = cachedGeo('recurve3_bow', () => buildTaperTube([
            [-0.14, -0.58, 0], [-0.04, -0.32, 0], [-0.14, 0, 0], [-0.04, 0.32, 0], [-0.14, 0.58, 0]
          ], 0.026, 0.026, 5, 10));
          add(w, bowCurve, gm, [0, 0.1 * s, 0], null, [s, s, s]);
          add(w, G.cyl(0.007 * s, 0.007 * s, 1.14 * s, 4), bm, [-0.14 * s, 0.1 * s, 0]);
          break;
        }
        case 'crossbow':
          add(w, G.box(0.08 * s, 0.09 * s, 0.66 * s), gm, [0, 0.08 * s, 0.22 * s]);
          add(w, buildTaperTube([[-0.36 * s, 0.10 * s, 0.40 * s], [0, 0.10 * s, 0.52 * s], [0.36 * s, 0.10 * s, 0.40 * s]], 0.025 * s, 0.025 * s, 5, 7), bm);
          break;
        case 'staff': {
          const st = cachedGeo('gnarled3_staff', () => buildTaperTube([
            [0, -0.15, 0], [0.03, 0.45, 0.02], [-0.03, 1.05, -0.02], [0.04, 1.58, 0.03]
          ], 0.038, 0.028, 6, 9));
          add(w, st, gm, [0, 0, 0], null, [s, s, s]);
          add(w, G.oct(0.15 * s, 0), bm, [0.04 * s, 1.72 * s, 0.03 * s]);
          add(w, G.torus(0.20 * s, 0.025 * s, 5, 12), gm, [0.04 * s, 1.72 * s, 0.03 * s]);
          break;
        }
        case 'wand':
          add(w, G.cyl(0.012 * s, 0.028 * s, 0.58 * s, 6), gm, [0, 0.24 * s, 0]);
          add(w, G.oct(0.058 * s, 0), bm, [0, 0.56 * s, 0]);
          break;
        case 'shield': {
          const sh = cachedGeo('heater2_shield', () => buildExtrude([
            [-0.36, 0.38], [0.36, 0.38], [0.34, -0.05], [0.22, -0.32], [0, -0.48], [-0.22, -0.32], [-0.34, -0.05]
          ], 0.045, 0.014));
          add(w, sh, bm, [0, 0, 0.08 * s], null, [s, s, s]);
          add(w, G.sphere(0.12 * s, 7, 5), gm, [0, 0.04 * s, 0.13 * s]);
          break;
        }
        case 'scythe': {
          add(w, G.cyl(0.030 * s, 0.034 * s, 1.78 * s, 7), gm, [0, 0.72 * s, 0]);
          const scy = cachedGeo('scythe2_blade', () => buildExtrude([
            [0, 0.06], [0.38, 0.02], [0.76, -0.18], [0.92, -0.36], [0.68, -0.24], [0.34, -0.08], [0, -0.06]
          ], 0.018, 0.006));
          add(w, scy, bm, [0, 1.58 * s, 0], null, [s, s, s]);
          break;
        }
        case 'sickle':
          add(w, G.cyl(0.025 * s, 0.028 * s, 0.26 * s, 6), gm, [0, 0, 0]);
          add(w, G.torus(0.20 * s, 0.030 * s, 5, 12, Math.PI * 1.15), bm, [0.12 * s, 0.26 * s, 0], [0, 0, 0.3]);
          break;
        case 'harpoon':
          add(w, G.cyl(0.028 * s, 0.032 * s, 1.52 * s, 7), gm, [0, 0.62 * s, 0]);
          add(w, G.cone(0.095 * s, 0.42 * s, 5), bm, [0, 1.46 * s, 0]);
          add(w, G.curvedClaw(), bm, [0.06 * s, 1.32 * s, 0], [0, 0, -2.4], [0.45 * s, 0.45 * s, 0.45 * s]);
          break;
        case 'pincerStaff':
          add(w, G.cyl(0.030 * s, 0.034 * s, 1.56 * s, 7), gm, [0, 0.64 * s, 0]);
          add(w, G.torus(0.18 * s, 0.035 * s, 5, 11, Math.PI * 1.4), bm, [0, 1.58 * s, 0], [0, 0, -Math.PI * 0.2]);
          break;
        case 'lute':
          add(w, G.sphere(0.24 * s, 9, 7), gm, [0, 0.16 * s, 0], null, [0.95, 1.18, 0.52]);
          add(w, G.cyl(0.028 * s, 0.034 * s, 0.58 * s, 6), bm, [0, 0.58 * s, 0]);
          break;
        case 'tome':
          add(w, G.box(0.32 * s, 0.42 * s, 0.09 * s), gm, [0, 0.15 * s, 0.06 * s], [0.25, 0, 0]);
          add(w, G.box(0.26 * s, 0.36 * s, 0.105 * s), bm, [0, 0.15 * s, 0.06 * s], [0.25, 0, 0]);
          break;
        case 'orb':
          add(w, G.sphere(0.18 * s, 10, 7), bm, [0, 0.20 * s, 0.08 * s]);
          add(w, G.torus(0.23 * s, 0.018 * s, 5, 14), gm, [0, 0.20 * s, 0.08 * s], [0.6, 0.4, 0]);
          break;
        case 'chains':
          for (let i = 0; i < 6; i++) {
            add(w, G.torus(0.072 * s, 0.022 * s, 5, 9), bm, [0, (0.08 + i * 0.15) * s, i * 0.04 * s], [i % 2 === 0 ? 0 : Math.PI / 2, 0, 0]);
          }
          break;
        case 'pistol':
          add(w, G.box(0.06 * s, 0.16 * s, 0.10 * s), gm, [0, 0, 0], [0.35, 0, 0]);
          add(w, G.cyl(0.028 * s, 0.036 * s, 0.38 * s, 7), bm, [0, 0.09 * s, 0.16 * s], [Math.PI / 2, 0, 0]);
          break;
        case 'gythka': {
          add(w, G.cyl(0.028 * s, 0.028 * s, 1.56 * s, 7), gm, [0, 0.42 * s, 0]);
          const tip = cachedGeo('gythka2_tip', () => buildExtrude([[0, 0], [0.16, 0.18], [0, 0.44], [-0.16, 0.18]], 0.018, 0.006));
          add(w, tip, bm, [0, 1.18 * s, 0], null, [s, s, s]);
          add(w, tip, bm, [0, -0.34 * s, 0], [Math.PI, 0, 0], [s, s, s]);
          break;
        }
        default:
          add(w, G.cyl(0.04 * s, 0.04 * s, 0.7 * s, 7), bm, [0, 0.35 * s, 0]);
      }
      return w;
    }

    /* ========================================================================
       HIGH-CRAFT STRUCTURAL ARCHETYPES
       ======================================================================== */

    /* ---- 1. REBUILT FIERCE DRAGON BUILDER (Big Angular Head, Long S-Neck, Smooth Haunched Legs, Curve-Embedded Spines!) ---- */
    function buildDragon(cfg) {
      const rig = createRig(cfg.name);
      const age = cfg.age || 'adult';
      // Distinct proportions per age: bigger head that reads clearly, long proud S-neck, lean keeled chest, proportioned ~1-1.35x horns!
      const ageSpec = {
        wyrmling: { headS: 1.54, neckLen: 0.88, wingSpan: 1.80, tailSegs: 4, chestW: 0.72, hornMul: 0.74, spineMul: 0.72, bulk: 0.84 },
        young:    { headS: 1.48, neckLen: 1.24, wingSpan: 2.50, tailSegs: 5, chestW: 0.86, hornMul: 0.90, spineMul: 0.98, bulk: 0.96 },
        adult:    { headS: 1.46, neckLen: 1.52, wingSpan: 3.18, tailSegs: 5, chestW: 0.96, hornMul: 1.04, spineMul: 1.22, bulk: 1.08 },
        ancient:  { headS: 1.50, neckLen: 1.78, wingSpan: 3.78, tailSegs: 6, chestW: 1.06, hornMul: 1.16, spineMul: 1.46, bulk: 1.16 }
      }[age] || { headS: 1.46, neckLen: 1.42, wingSpan: 2.9, tailSegs: 5, chestW: 0.94, hornMul: 1.00, spineMul: 1.12, bulk: 1.04 };

      // Per-surface texture scaling: large scales on back/torso, sleek fine scales on limbs/head/neck, smooth scute sheen on belly!
      const backSkin = mat(cfg.color, {
        rough: cfg.metallic ? 0.24 : 0.48, metal: cfg.metallic ? 0.84 : 0.16,
        tex: 'scalesLarge', bumpScale: 0.028,
        emissive: cfg.emissive || 0x000000, emissiveIntensity: cfg.emissiveIntensity || 0
      });
      const limbSkin = mat(cfg.color, {
        rough: cfg.metallic ? 0.26 : 0.50, metal: cfg.metallic ? 0.80 : 0.14,
        tex: 'scalesFine', bumpScale: 0.011,
        emissive: cfg.emissive || 0x000000, emissiveIntensity: cfg.emissiveIntensity || 0
      });
      const belly = mat(cfg.bellyColor || cfg.color, {
        rough: cfg.metallic ? 0.30 : 0.44, metal: cfg.metallic ? 0.68 : 0.10,
        tex: 'belly', bumpScale: 0.011
      });
      const accent = mat(cfg.accentColor || cfg.color, {
        rough: 0.34, metal: cfg.metallic ? 0.86 : 0.24, tex: 'scalesFine', bumpScale: 0.015
      });
      const wingMem = mat(cfg.wingColor || cfg.bellyColor || cfg.color, {
        rough: 0.56, metal: cfg.metallic ? 0.32 : 0.04,
        tex: 'membrane', bumpScale: 0.022,
        doubleSided: true, transparent: !!cfg.translucentWings, opacity: cfg.translucentWings ? 0.68 : 1
      });
      const eyeM = mat(cfg.eyeColor || 0xffcc22, { emissive: cfg.eyeColor || 0xffaa00, emissiveIntensity: 1.05, rough: 0.10, tex: 'none' });
      const hornM = mat(cfg.hornColor || 0x241d19, { rough: 0.30, metal: cfg.metallic ? 0.62 : 0.18, tex: 'bone', bumpScale: 0.018 });

      const bw = ageSpec.chestW * (cfg.widthMul || 1);
      const bl = 1.92 * (cfg.lenMul || 1);
      const bY = 1.16 * ageSpec.bulk;

      // Sculpted lean keeled chest + tucked waist + muscular pelvis (NOT round!)
      add(rig.body, G.torsoDragon(), backSkin, [0, bY + 0.06, 0], [Math.PI / 2 - 0.10, 0, 0], [bw, bl * 0.66, bw * 1.08]);

      // Ventral armored belly plates following the exact torso taper
      for (let i = 0; i < 6; i++) {
        const u = i / 5;
        const z = (0.40 - u * 0.78) * bl;
        const yOff = -0.10 * bw + (u - 0.35) * 0.06 * bw;
        const scR = (0.34 - Math.abs(u - 0.25) * 0.14) * bw;
        add(rig.body, G.torus(scR, 0.048 * bw, 5, 10, Math.PI), belly, [0, bY + yOff, z], [0.14, 0, Math.PI]);
      }

      // Curve-embedded dorsal back spines hugging the exact tapered spine contour (NEVER floating!)
      const spineCount = Math.min(7, cfg.spineCount || (age === 'ancient' ? 7 : age === 'adult' ? 6 : 5));
      const backCurvePts = [
        [0, bY + 0.22 * bw, 0.46 * bl],
        [0, bY + 0.24 * bw, 0.12 * bl],
        [0, bY + 0.16 * bw, -0.18 * bl],
        [0, bY + 0.20 * bw, -0.52 * bl]
      ];
      addSpinesAlongCurve(rig.body, backCurvePts, 0.28 * bw, 0.20 * bw, spineCount, accent, {
        uMin: 0.06, uMax: 0.94,
        height: 0.44 * ageSpec.spineMul * (cfg.spineHeight || 1),
        width: 0.30 * ageSpec.spineMul
      });

      // Long sleek sinuous S-curve dragon neck (fixed outward normals + curve-embedded dorsal crest spines!)
      const neck = grp('neck');
      neck.position.set(0, bY + 0.20 * bw, 0.48 * bl);
      const nLen = ageSpec.neckLen * (cfg.neckMul || 1);
      const neckPts = [
        [0, -0.06, -0.10],
        [0, nLen * 0.36, nLen * 0.34],
        [0, nLen * 0.80, nLen * 0.16],
        [0, nLen * 1.14, nLen * 0.46]
      ];
      add(neck, buildTaperTube(neckPts, 0.28 * bw, 0.16 * bw, 8, 11, { rings: 4, ringAmp: 0.03 }), limbSkin);
      addSpinesAlongCurve(neck, neckPts, 0.26 * bw, 0.16 * bw, 4, accent, {
        uMin: 0.18, uMax: 0.86,
        height: 0.36 * ageSpec.spineMul,
        width: 0.24 * ageSpec.spineMul
      });
      rig.body.add(neck);
      rig.neck = neck;

      // LARGE FIERCE ANGULAR DRAGON HEAD (curved brows, recessed hooded eyes, ~1-1.3x swept horns, embedded teeth!)
      const rawHL = cfg.hornLen ? (0.74 + (cfg.hornLen - 0.74) * 0.42) : 0.86;
      const { head, jaw } = makeJawedHead({
        scale: 0.90 * ageSpec.headS * (cfg.headScale || 1),
        skinMat: limbSkin, accentMat: accent, eyeMat: eyeM, hornMat: hornM,
        hornStyle: cfg.hornStyle || 'swept',
        hornLen: Math.min(1.16, rawHL * ageSpec.hornMul),
        doubleHorns: age === 'adult' || age === 'ancient' || !!cfg.doubleHorns,
        chinSpikes: age === 'ancient' || !!cfg.chinSpikes,
        snoutLen: cfg.snoutLen || 0.94
      });
      head.position.set(0, nLen * 1.12, nLen * 0.46);
      neck.add(head);
      rig.head = head;
      rig.jaw = jaw;

      // Smooth Muscular Tapered Dragon Legs with Haunches (NO segmented chainmail sausages!)
      const legLen = 1.12 * ageSpec.bulk;
      if (!cfg.wyvernLegs) {
        const fL = makeLimb(legLen, 0.17 * bw, 0.098 * bw, limbSkin, { smoothLeg: true, haunch: true, end: 'claw', clawMat: hornM, bendZ: 0.10, restRot: [0.22, 0, 0.08], name: 'leftArm' });
        const fR = makeLimb(legLen, 0.17 * bw, 0.098 * bw, limbSkin, { smoothLeg: true, haunch: true, end: 'claw', clawMat: hornM, bendZ: 0.10, restRot: [0.22, 0, -0.08], name: 'rightArm' });
        fL.position.set(-0.36 * bw, bY - 0.04, 0.40 * bl);
        fR.position.set(0.36 * bw, bY - 0.04, 0.40 * bl);
        rig.body.add(fL, fR);
        rig.leftArm = fL; rig.rightArm = fR;
      }
      const bL = makeLimb(legLen * 1.08, 0.21 * bw, 0.108 * bw, limbSkin, { smoothLeg: true, haunch: true, end: 'claw', clawMat: hornM, bendZ: -0.14, name: 'leftLeg' });
      const bR = makeLimb(legLen * 1.08, 0.21 * bw, 0.108 * bw, limbSkin, { smoothLeg: true, haunch: true, end: 'claw', clawMat: hornM, bendZ: -0.14, name: 'rightLeg' });
      bL.position.set(-0.36 * bw, bY + 0.02, -0.44 * bl);
      bR.position.set(0.36 * bw, bY + 0.02, -0.44 * bl);
      rig.body.add(bL, bR);
      rig.leftLeg = bL; rig.rightLeg = bR;

      // Sweeping Multi-Fingered Webbed Wings (outward normals!)
      const wStyle = cfg.wingStyle || 'dragon';
      const wSpan = ageSpec.wingSpan * (cfg.wingMul || 1);
      const wChord = wSpan * 0.56;
      const wL = makeWing(wStyle, wSpan, wChord, limbSkin, wingMem, -1, [0.16, 0.24, 0]);
      const wR = makeWing(wStyle, wSpan, wChord, limbSkin, wingMem, 1, [0.16, -0.24, 0]);
      wL.position.set(-0.26 * bw, bY + 0.30 * bw, 0.26 * bl);
      wR.position.set(0.26 * bw, bY + 0.30 * bw, 0.26 * bl);
      rig.body.add(wL, wR);
      rig.leftWing = wL; rig.rightWing = wR;

      // Whip-Tapered Articulated Tail with Embedded Dorsal Spines (NEVER floating!)
      const tail = makeChain(ageSpec.tailSegs, 0.24 * bw, 0.04 * bw, 0.44 * (cfg.tailMul || 1), limbSkin, {
        dir: [0, -0.06, -1], spines: true, spineMat: accent,
        tip: cfg.tailTip || (age === 'ancient' ? 'spade' : 'none'), tipMat: hornM, curveX: 0.04, name: 'tail'
      });
      tail.position.set(0, bY + 0.02, -0.54 * bl);
      rig.body.add(tail);
      rig.tail = tail;

      if (age === 'ancient') {
        for (const sx of [-1, 1]) {
          add(rig.body, G.featherBlade(), accent, [sx * 0.38 * bw, bY + 0.26 * bw, 0.36 * bl], [-0.55, sx * 0.42, -sx * 0.72], [0.40 * bw, 0.58 * bw, 0.30 * bw]);
          add(rig.body, G.featherBlade(), accent, [sx * 0.36 * bw, bY + 0.20 * bw, -0.34 * bl], [-0.65, sx * 0.38, -sx * 0.78], [0.32 * bw, 0.46 * bw, 0.26 * bw]);
        }
      }
      if (cfg.extraFn) cfg.extraFn(rig, { skin: backSkin, limbSkin, belly, accent, hornM, eyeM, bw, bl, bY });
      return finalize(rig, cfg.size || 'Large');
    }

    /* ---- 2. REBUILT DETAILED HUMANOID / ROBED CASTER / GIANT / GENIE / KNIGHT BUILDER ---- */
    function buildHumanoid(cfg) {
      const rig = createRig(cfg.name);
      const isBone = !!cfg.skull || !!cfg.skeletal;
      const faceStyle = inferFaceProfile(cfg);
      const autoSkinTex = isBone ? 'bone'
        : (cfg.headType === 'beak' ? 'feathers'
        : (cfg.headType === 'beast' ? 'fur'
        : (faceStyle === 'mummy' ? 'skinWrapped'
        : (faceStyle === 'undead' ? 'skinUndead'
        : (faceStyle === 'brute' || faceStyle === 'goblin' ? 'skinWarty'
        : (faceStyle === 'giant' || faceStyle === 'dwarf' ? 'skinGiant'
        : (faceStyle === 'fiend' ? 'skinFiend' : 'skinSmooth')))))));
      const skin = mat(cfg.skinColor || 0xc8a484, {
        rough: cfg.skinRough !== undefined ? cfg.skinRough : (isBone ? 0.56 : (faceStyle === 'undead' || faceStyle === 'mummy' ? 0.88 : 0.64)),
        metal: cfg.skinMetal || 0.04,
        tex: cfg.skinTex || autoSkinTex,
        transparent: !!cfg.ghostly, opacity: cfg.ghostly ? 0.58 : 1,
        emissive: cfg.skinEmissive || 0x000000, emissiveIntensity: cfg.skinEmissive ? 0.5 : 0
      });
      const armorMetal = cfg.armorMetal !== undefined ? cfg.armorMetal : 0.52;
      const armor = mat(cfg.armorColor || 0x524a42, {
        rough: cfg.armorRough !== undefined ? cfg.armorRough : (armorMetal >= 0.55 ? 0.28 : 0.72),
        metal: armorMetal,
        tex: cfg.armorTex || (armorMetal >= 0.55 ? 'metal' : (cfg.lowerBody === 'robe' ? 'cloth' : 'skinSmooth')),
        transparent: !!cfg.ghostly, opacity: cfg.ghostly ? 0.65 : 1
      });
      const cloth = mat(cfg.clothColor || cfg.armorColor || 0x423028, {
        rough: 0.86, metal: 0.03, tex: 'cloth', bumpScale: 0.015, doubleSided: true,
        transparent: !!cfg.ghostly, opacity: cfg.ghostly ? 0.6 : 1
      });
      const accent = mat(cfg.accentColor || 0xc8a040, { rough: 0.28, metal: 0.78, tex: 'metal' });
      const eyeM = mat(cfg.eyeColor || 0xffe490, { emissive: cfg.eyeColor || 0xffaa22, emissiveIntensity: 0.92, rough: 0.12, tex: 'none' });

      const w = cfg.width || 1.0;
      const h = cfg.heightMul || 1.0;
      const hunch = cfg.hunch || 0;
      const legLen = 0.88 * h;
      const hipY = cfg.floating ? 1.15 : legLen;
      const isRobe = cfg.lowerBody === 'robe';

      // Lower body (Tailored Split Layered Robe, Ghost Tail, Serpent, Centaur, Spider, or Sculpted Legs)
      if (isRobe) {
        // Anchor skirt cleanly to hipY (eliminates any waist gap on floating robed characters like Pixie & Archmage!)
        const robeBaseY = hipY - legLen;
        add(rig.body, G.robeSkirt(), cloth, [0, robeBaseY + 0.02, -0.02], null, [w * 0.94, legLen * 1.04, w * 0.86]);
        add(rig.body, G.torus(0.45 * w, 0.030, 5, 14), accent, [0, robeBaseY + 0.06, -0.02], [Math.PI / 2, 0, 0]);
        add(rig.body, G.box(0.24 * w, legLen * 0.86, 0.045), armor, [0, robeBaseY + legLen * 0.48, 0.30 * w], [-0.14, 0, 0]);
        add(rig.body, G.box(0.08 * w, legLen * 0.86, 0.055), accent, [0, robeBaseY + legLen * 0.48, 0.31 * w], [-0.14, 0, 0]);
        for (const sx of [-1, 1]) {
          add(rig.body, G.featherBlade(), cloth, [sx * 0.32 * w, robeBaseY + legLen * 0.96, 0.08 * w], [0.08, sx * 0.32, Math.PI - sx * 0.16], [0.78 * w, legLen * 0.78, 0.46 * w]);
        }
        const lL = grp('leftLeg'); lL.position.set(-0.16 * w, robeBaseY + 0.25, 0.04);
        const lR = grp('rightLeg'); lR.position.set(0.16 * w, robeBaseY + 0.25, 0.04);
        add(lL, G.sphere(0.11, 7, 5), armor, [0, -0.18, 0.14], null, [0.92, 0.56, 1.55]);
        add(lR, G.sphere(0.11, 7, 5), armor, [0, -0.18, 0.14], null, [0.92, 0.56, 1.55]);
        rig.body.add(lL, lR); rig.leftLeg = lL; rig.rightLeg = lR;
      } else if (cfg.lowerBody === 'ghostTail' || cfg.lowerBody === 'genieVortex') {
        rig.floating = true;
        rig.flyHeight = cfg.flyHeight || 0.42;
        if (cfg.lowerBody === 'genieVortex') {
          // REBUILT LIVING ELEMENTAL GENIE VORTEX TAIL (Dao/Djinni/Efreeti/Marid): swirling smoke/cloud/flame/wave rings driven live in rig.onUpdate!
          const vCol = cfg.vortexColor || cfg.clothColor || 0x5588cc;
          const vGlow = cfg.vortexGlow || cfg.accentColor || vCol;
          const vCoreM = mat(vCol, { rough: 0.36, transparent: true, opacity: 0.80, emissive: vGlow, emissiveIntensity: 0.48, tex: 'none' });
          const vRingM = mat(vGlow, { rough: 0.24, transparent: true, opacity: 0.62, emissive: vGlow, emissiveIntensity: 0.72, tex: 'none', doubleSided: true });
          vRingM.depthWrite = false;
          // Sinuous tapered swirling tail core curving gracefully down into an elemental funnel
          const gt = buildTaperTube([
            [0, hipY + 0.04, 0], [0.06 * w, hipY * 0.66, -0.06], [-0.08 * w, hipY * 0.32, -0.18],
            [0.05 * w, -0.04, -0.34], [0, -0.30, -0.48]
          ], 0.38 * w, 0.03, 8, 12, { flute: 5 });
          add(rig.body, gt, vCoreM);
          // 4 stacked tilted spiral wind/smoke/flame/wave rings rotating at staggered speeds in rig.onUpdate!
          const gRings = [];
          for (let r = 0; r < 4; r++) {
            const frac = r / 3;
            const ringR = (0.48 - frac * 0.26) * w;
            const rg = grp(`genieRing_${r}`);
            rg.position.set(0, hipY * (0.86 - frac * 0.72), -frac * 0.24);
            add(rg, G.torus(ringR, (0.075 - frac * 0.015) * w, 5, 14, Math.PI * 1.55), r % 2 === 0 ? vRingM : vCoreM, [0, 0, 0], [Math.PI / 2 + 0.16, 0, r * 1.2]);
            rig.body.add(rg); rig.animatedParts.push(rg); gRings.push(rg);
          }
          // 2 curling trailing elemental wisps mapped to rig.tentacles so they billow in idle!
          for (const sx of [-1, 1]) {
            const wisp = makeCurvedTentacle([[0, 0, 0], [sx * 0.28 * w, -0.34, -0.14], [sx * 0.44 * w, -0.74, -0.34], [sx * 0.24 * w, -1.06, -0.52]], 0.095 * w, 0.018 * w, vRingM, { name: 'genieWisp_' + sx });
            wisp.position.set(sx * 0.26 * w, hipY * 0.72, -0.06);
            rig.body.add(wisp); rig.tentacles.push(wisp);
          }
          rig.onUpdate = (t) => {
            gRings.forEach((rg, idx) => {
              rg.rotation.y = t * (2.2 + idx * 0.75) * (idx % 2 === 0 ? 1 : -1);
              rg.position.x = Math.sin(t * 2.4 + idx * 1.3) * 0.06 * (idx + 1);
            });
            vRingM.emissiveIntensity = 0.62 + Math.sin(t * 5.2) * 0.22;
          };
        } else {
          const gt = buildTaperTube([[0, hipY, 0], [0, hipY - 0.42 * h, -0.10], [0.06, hipY - 0.88 * h, -0.24], [-0.04, hipY - 1.25 * h, -0.45]], 0.34 * w, 0.02, 8, 10, { flute: 5 });
          add(rig.body, gt, cloth);
        }
      } else if (cfg.lowerBody === 'serpent') {
        const sMat = cfg.serpentMat || skin;
        const coil = buildTaperTube([
          [0, hipY * 0.85, 0], [0.22 * w, hipY * 0.42, -0.18], [0.55 * w, 0.18, -0.35],
          [0.12 * w, 0.15, -0.88], [-0.48 * w, 0.14, -0.62], [-0.52 * w, 0.12, -1.25]
        ], 0.34 * w, 0.08 * w, 8, 14, { rings: 10, ringAmp: 0.04 });
        add(rig.body, coil, sMat);
        const sTail = makeChain(4, 0.20 * w, 0.04 * w, 0.34, sMat, { dir: [0, -0.04, -1], curveY: 0.22, spines: !!cfg.tailSpines, spineMat: accent, name: 'tail' });
        sTail.position.set(-0.48 * w, 0.16, -1.18);
        rig.body.add(sTail); rig.tail = sTail;
      } else if (cfg.lowerBody === 'centaur' || cfg.lowerBody === 'lamia') {
        const coat = mat(cfg.horseColor || 0x7c4f2b, { rough: 0.72, tex: 'fur' });
        const hoof = mat(0x221a14, { rough: 0.38, tex: 'bone' });
        add(rig.body, G.torsoQuad(), coat, [0, hipY + 0.08, -0.60 * w], [Math.PI / 2, 0, 0], [0.92 * w, 0.96 * w, 0.92 * w]);
        const coords = [[-0.25 * w, 0.02, 'leftLeg'], [0.25 * w, 0.02, 'rightLeg'], [-0.25 * w, -1.12 * w, 'backL'], [0.25 * w, -1.12 * w, 'backR']];
        coords.forEach(([lx, lz, nm], idx) => {
          const lg = makeLimb(legLen, 0.13 * w, 0.08 * w, coat, { end: cfg.lowerBody === 'lamia' ? 'paw' : 'hoof', clawMat: hoof, bendAngle: idx >= 2 ? 0.24 : -0.1, name: nm });
          lg.position.set(lx, hipY, lz);
          rig.body.add(lg);
          if (idx === 0) rig.leftLeg = lg; else if (idx === 1) rig.rightLeg = lg; else rig.extraLegs.push(lg);
        });
        const hTail = makeChain(4, 0.08 * w, 0.04 * w, 0.22, accent, { dir: [0, -0.55, -0.85], name: 'tail' });
        hTail.position.set(0, hipY + 0.18, -1.32 * w);
        rig.body.add(hTail); rig.tail = hTail;
      } else if (cfg.lowerBody === 'spider') {
        const chit = mat(cfg.spiderColor || 0x1d1824, { rough: 0.30, metal: 0.28, tex: 'chitin' });
        add(rig.body, G.domedShell(0.68 * w), chit, [0, hipY + 0.10, -0.85 * w], null, [0.96, 0.85, 1.28]);
        add(rig.body, G.sphere(0.42 * w, 9, 7), chit, [0, hipY + 0.06, -0.12]);
        for (let i = 0; i < 4; i++) {
          for (const sx of [-1, 1]) {
            const spLeg = grp(`spiderLeg_${sx}_${i}`);
            spLeg.position.set(sx * 0.32 * w, hipY + 0.08, (-0.06 - i * 0.28) * w);
            const lgGeo = buildTaperTube([[0, 0, 0], [sx * 0.56 * w, 0.38 * w, 0], [sx * 0.92 * w, -0.78 * w, 0]], 0.072 * w, 0.022 * w, 5, 7);
            add(spLeg, lgGeo, chit);
            rig.body.add(spLeg); rig.extraLegs.push(spLeg);
          }
        }
      } else {
        const lL = makeLimb(legLen, 0.145 * w, 0.095 * w, cfg.skeletal ? skin : armor, { jointMat: accent, end: cfg.footEnd || 'boot', clawMat: cloth, bendAngle: cfg.digitigrade ? 0.36 : 0, name: 'leftLeg' });
        const lR = makeLimb(legLen, 0.145 * w, 0.095 * w, cfg.skeletal ? skin : armor, { jointMat: accent, end: cfg.footEnd || 'boot', clawMat: cloth, bendAngle: cfg.digitigrade ? 0.36 : 0, name: 'rightLeg' });
        lL.position.set(-0.19 * w, hipY, 0);
        lR.position.set(0.19 * w, hipY, 0);
        rig.body.add(lL, lR); rig.leftLeg = lL; rig.rightLeg = lR;
      }

      // Sculpted Upper Torso (Clear Shoulder Separation + Natural Gut on bellyBulge!)
      const torsoH = 0.68 * h;
      const torsoGroup = grp('torso');
      torsoGroup.position.set(0, hipY, 0);
      torsoGroup.rotation.x = hunch;
      rig.body.add(torsoGroup);

      if (cfg.skeletal) {
        add(torsoGroup, G.cyl(0.065 * w, 0.065 * w, torsoH, 7), skin, [0, torsoH * 0.5, -0.05]);
        for (let r = 0; r < 5; r++) {
          add(torsoGroup, G.torus((0.18 + Math.sin((r / 4) * Math.PI) * 0.06) * w, 0.028 * w, 5, 11), skin, [0, torsoH * (0.28 + r * 0.15), 0.02], [Math.PI * 0.48, 0, 0], [1.18, 0.78, 1]);
        }
        add(torsoGroup, G.sphere(0.22 * w, 8, 6), skin, [0, 0.06, 0], null, [1.45, 0.55, 0.85]);
      } else {
        add(torsoGroup, G.torsoHumanoid(), cfg.bareChest ? skin : armor, [0, 0, 0], null, [w * 1.12, torsoH * 1.24, w * 1.08]);
        if (cfg.bellyBulge) {
          // Natural drooping lower gut positioned low on the waist (leaving shoulders & chest distinct!)
          add(torsoGroup, G.sphere(0.27 * w, 9, 7), skin, [0, torsoH * 0.18, 0.14 * w], null, [1.06, 0.84, 0.94]);
        }
        add(torsoGroup, G.torus(0.25 * w, 0.044 * w, 5, 14), accent, [0, 0.11, 0], [Math.PI / 2, 0, 0], [1.14, 0.82, 1]);
        add(torsoGroup, G.oct(0.072 * w, 0), accent, [0, 0.11, 0.24 * w]);
        if (isRobe) {
          // Broad sculpted shoulder mantle/shawl & crossed embroidered lapels (breaks cone silhouette!)
          add(torsoGroup, G.torus(0.35 * w, 0.068 * w, 5, 14), cloth, [0, torsoH * 0.86, 0], [Math.PI / 2 + 0.12, 0, 0], [1.24, 0.84, 1]);
          add(torsoGroup, G.torus(0.36 * w, 0.024 * w, 4, 14), accent, [0, torsoH * 0.80, 0], [Math.PI / 2 + 0.12, 0, 0], [1.24, 0.84, 1]);
          for (const sx of [-1, 1]) {
            add(torsoGroup, G.box(0.058 * w, torsoH * 0.72, 0.04), accent, [sx * 0.12 * w, torsoH * 0.48, 0.24 * w], [0, 0, -sx * 0.18]);
          }
        } else if (!cfg.lowerBody || cfg.lowerBody === 'legs') {
          add(torsoGroup, G.featherBlade(), cloth, [0, 0.10, 0.22 * w], [0.12, 0, Math.PI], [0.92 * w, 0.54 * h, 0.42]);
        }

        // Sculpted TRAPEZIUS / SHOULDER YOKE + ARMORED GORGET so heads never perch on thin necks or bare cones!
        const trapMat = cfg.bareChest ? skin : (isRobe ? cloth : armor);
        const trapW = (faceStyle === 'brute' || faceStyle === 'giant' ? 0.34 : 0.28) * w;
        add(torsoGroup, G.cyl(trapW * 0.62, trapW * 1.18, 0.16 * h, 8), trapMat, [0, torsoH * 0.94, -0.02], null, [1.22, 1.0, 0.82]);
        if (armorMetal >= 0.45 && !isRobe && !cfg.bareChest) {
          add(torsoGroup, G.torus(0.20 * w, 0.036 * w, 5, 12), accent, [0, torsoH * 0.96, 0.01], [Math.PI / 2 + 0.10, 0, 0], [1.10, 0.95, 1]);
        }
      }

      if (cfg.cape) {
        const capeGeo = cachedGeo(`cape2_${w.toFixed(2)}_${h.toFixed(2)}`, () => paintVerts(buildCurvedCape(0.76 * w, torsoH + legLen * 0.78), { top: 0xffffff, bot: 0x90888c, inPlace: true }));
        add(torsoGroup, capeGeo, cloth, [0, torsoH * 0.20, -0.22 * w], [0.10, 0, 0]);
        if (cfg.collar) {
          // FIXED OPEN-FRONT HIGH COLLAR (thetaStart = 0.36*PI, thetaLength = 1.28*PI wraps ONLY around sides & back — NEVER clips Vampire/Archmage mouth!)
          add(torsoGroup, G.cyl(0.42 * w, 0.28 * w, 0.34, 10, 1, true, Math.PI * 0.36, Math.PI * 1.28), cloth, [0, torsoH + 0.10, -0.06], [0.16, 0, 0]);
          add(torsoGroup, G.torus(0.41 * w, 0.025 * w, 5, 14, Math.PI * 1.22), accent, [0, torsoH + 0.26, -0.09], [Math.PI / 2 + 0.16, 0, Math.PI * 0.89]);
        }
      }
      if (cfg.pauldrons) {
        for (const sx of [-1, 1]) {
          add(torsoGroup, G.domedShell(0.22 * w), accent, [sx * 0.44 * w, torsoH * 0.92, 0], [0, 0, -sx * 0.25], [1.18, 0.75, 1.05]);
          add(torsoGroup, G.torus(0.20 * w, 0.025 * w, 5, 12), armor, [sx * 0.44 * w, torsoH * 0.82, 0], [Math.PI / 2, 0, -sx * 0.25]);
          if (cfg.spikedPauldrons) {
            addCurvedHorn(torsoGroup, 'swept', 0.32 * w, 0.045 * w, accent, [sx * 0.48 * w, torsoH * 1.02, 0], sx);
          }
        }
      }

      // Contoured Articulated Arms (clearly separated shoulders + flared robe sleeves on robed casters!)
      const armLen = (cfg.armLenMul || 1) * 0.78 * h;
      const armEnd = cfg.armEnd || 'hand';
      const lDeltaX = cfg.leftArmPose ? (cfg.leftArmPose[0] + 0.25) : (isRobe ? -0.18 : 0);
      const rDeltaX = cfg.rightArmPose ? (cfg.rightArmPose[0] + 0.40) : (isRobe ? -0.18 : 0);
      const armSplay = isRobe ? 0.24 : 0.16;
      const aL = makeLimb(armLen, 0.118 * w, 0.084 * w, cfg.bareArms ? skin : armor, {
        lowerMat: skin, jointMat: accent, end: armEnd, clawMat: accent,
        sleeveMat: (isRobe && !cfg.bareArms) ? cloth : null,
        restRot: [lDeltaX, 0, armSplay], name: 'leftArm'
      });
      const aR = makeLimb(armLen, 0.118 * w, 0.084 * w, cfg.bareArms ? skin : armor, {
        lowerMat: skin, jointMat: accent, end: armEnd, clawMat: accent,
        sleeveMat: (isRobe && !cfg.bareArms) ? cloth : null,
        restRot: [rDeltaX, 0, -armSplay], name: 'rightArm'
      });
      aL.position.set(-0.42 * w, torsoH * 0.90, 0);
      aR.position.set(0.42 * w, torsoH * 0.90, 0);
      torsoGroup.add(aL, aR);
      rig.leftArm = aL; rig.rightArm = aR;

      if (cfg.extraArmPairs) {
        for (let p = 0; p < cfg.extraArmPairs; p++) {
          for (const sx of [-1, 1]) {
            const ea = makeLimb(armLen * 0.92, 0.095 * w, 0.07 * w, skin, { end: cfg.extraArmEnd || armEnd, clawMat: accent, restRot: [-p * 0.15, 0, -sx * (0.38 + p * 0.12)], name: `extraArm_${p}_${sx}` });
            ea.position.set(sx * 0.36 * w, torsoH * (0.68 - p * 0.20), 0.04);
            if (cfg.extraWeapon) {
              const ew = makeWeapon(cfg.extraWeapon, mat(cfg.weaponColor || 0xc8d0da, { metal: 0.84, rough: 0.22, tex: 'metal' }), accent, 0.85 * h);
              ew.position.set(0, -armLen * 0.92, 0.06); ew.rotation.x = Math.PI * 0.42;
              ea.userData.poseGroup.add(ew); rig.weapons.push(ew);
            }
            torsoGroup.add(ea); rig.extraArms.push(ea);
          }
        }
      }

      if (cfg.rightWeapon) {
        const rw = makeWeapon(cfg.rightWeapon, mat(cfg.weaponColor || 0xc4ccd6, { metal: 0.84, rough: 0.24, tex: 'metal', emissive: cfg.weaponGlow || 0x000000, emissiveIntensity: cfg.weaponGlow ? 0.8 : 0 }), accent, (cfg.weaponScale || 1) * h);
        if (cfg.weaponPose === 'shoulder') {
          // Net shaft angle = armX (-1.35) + rwX (+0.72) = -0.63 rad => shaft leans UP (+0.81 Y) & BACK (-0.59 Z) over shoulder, splayed slightly outward!
          rw.position.set(0.06, -armLen * 0.94, 0.04);
          rw.rotation.set(0.72, 0, -0.24);
        } else {
          rw.position.set(0, -armLen, 0.06);
          rw.rotation.set(Math.PI * 0.42, 0, 0);
        }
        aR.userData.poseGroup.add(rw); rig.weapons.push(rw);
      }
      if (cfg.leftWeapon) {
        const lw = makeWeapon(cfg.leftWeapon, mat(cfg.leftWeaponColor || cfg.weaponColor || 0x9aa4b0, { metal: 0.78, rough: 0.28, tex: 'metal', emissive: cfg.leftWeaponGlow || 0x000000, emissiveIntensity: cfg.leftWeaponGlow ? 0.75 : 0 }), accent, (cfg.leftWeaponScale || cfg.weaponScale || 1) * h);
        lw.position.set(0, -armLen, 0.08);
        lw.rotation.set(cfg.leftWeapon === 'shield' ? 0 : Math.PI * 0.42, cfg.leftWeapon === 'shield' ? -0.35 : 0, 0);
        aL.userData.poseGroup.add(lw); rig.weapons.push(lw);
      }

      const headScale = (cfg.headScale || 1) * (0.88 + w * 0.14);
      if (cfg.headType === 'beak') {
        const { head, jaw } = makeBeakedHead({ scale: headScale * 0.86, skinMat: skin, beakMat: accent, eyeMat: eyeM, earTufts: cfg.earTufts, crest: cfg.crest, crestMat: cloth });
        head.position.set(0, torsoH + 0.18 * h, 0.05);
        torsoGroup.add(head); rig.head = head; rig.jaw = jaw;
      } else if (cfg.headType === 'beast') {
        const { head, jaw } = makeJawedHead({
          scale: headScale * 0.68, skinMat: skin, accentMat: accent, eyeMat: eyeM,
          hornMat: mat(cfg.hornColor || 0xd6cab2, { rough: 0.34, tex: 'bone' }),
          hornStyle: cfg.hornStyle || 'ears', hornLen: cfg.hornLen || 0.78, snoutLen: cfg.snoutLen || 0.72
        });
        head.position.set(0, torsoH + 0.20 * h, 0.08);
        torsoGroup.add(head); rig.head = head; rig.jaw = jaw;
      } else if (cfg.twoHeads) {
        for (const sx of [-1, 1]) {
          const { head, jaw } = makeHumanoidHead({ scale: headScale * 0.9, faceStyle, skinMat: skin, accentMat: armor, eyeMat: eyeM, tusks: cfg.tusks, hairMat: cloth });
          head.position.set(sx * 0.24 * w, torsoH + 0.18 * h, 0.04);
          torsoGroup.add(head);
          if (sx < 0) { rig.head = head; rig.jaw = jaw; } else rig.extraHeads.push(head);
        }
      } else {
        const hRes = makeHumanoidHead({
          scale: headScale, skinMat: skin,
          faceStyle,
          lipColor: cfg.lipColor,
          accentMat: cfg.helmColor ? mat(cfg.helmColor, { rough: cfg.helmMetal >= 0.5 ? 0.26 : 0.74, metal: cfg.helmMetal || 0.2, tex: cfg.helmMetal >= 0.5 ? 'metal' : 'cloth' }) : accent,
          trimMat: accent,
          eyeMat: eyeM, skull: cfg.skull, crownMat: cfg.crown ? accent : null,
          flameMat: cfg.headFlame ? mat(cfg.headFlame, { emissive: cfg.headFlame, emissiveIntensity: 1.1, tex: 'none' }) : null,
          cyclops: cfg.cyclops, faceless: cfg.faceless, tusks: cfg.tusks,
          predatorEyes: !!cfg.predatorEyes || !!cfg.horns || !!cfg.tusks, slitEyes: !!cfg.slitEyes,
          sharpHair: !!cfg.sharpHair,
          beardMat: cfg.beardColor ? mat(cfg.beardColor, { rough: 0.86, tex: 'fur', emissive: cfg.beardGlow || 0x000000, emissiveIntensity: cfg.beardGlow ? 0.9 : 0 }) : null,
          hairMat: cfg.hairColor ? mat(cfg.hairColor, { rough: 0.84, tex: 'fur' }) : null,
          ears: cfg.ears, helm: cfg.helm, plumeMat: cfg.plumeColor ? mat(cfg.plumeColor, { rough: 0.68, tex: 'feathers' }) : null,
          horns: cfg.horns, hornScale: cfg.hornScale,
          hornMat: cfg.hornColor ? mat(cfg.hornColor, { rough: 0.36, tex: 'bone' }) : null,
          haloMat: cfg.halo ? mat(0xffe680, { emissive: 0xffcc33, emissiveIntensity: 1.1, tex: 'none' }) : null,
          tentacleFace: cfg.tentacleFace, snakeHair: cfg.snakeHair,
          snakeMat: cfg.snakeColor ? mat(cfg.snakeColor, { rough: 0.40, tex: 'scalesFine' }) : null
        });
        hRes.head.position.set(0, torsoH + 0.24 * h, 0.02);
        torsoGroup.add(hRes.head); rig.head = hRes.head; rig.jaw = hRes.jaw;
        if (hRes.faceTentacles) {
          hRes.faceTentacles.forEach(ft => rig.tentacles.push(ft));
        }
      }

      if (cfg.wings) {
        const wSpan = (cfg.wingSpan || 1.75) * h;
        const wBone = mat(cfg.wingBoneColor || cfg.wingColor || cfg.skinColor || 0x554444, { rough: 0.48, tex: cfg.wings === 'feathered' ? 'feathers' : 'skinSmooth' });
        const wMem = mat(cfg.wingColor || 0x884444, {
          rough: 0.58, tex: cfg.wings === 'feathered' ? 'feathers' : 'membrane', doubleSided: true,
          transparent: cfg.wings === 'insect' || cfg.wings === 'energy',
          opacity: cfg.wings === 'insect' ? 0.68 : (cfg.wings === 'energy' ? 0.84 : 1),
          emissive: cfg.wingGlow || 0x000000, emissiveIntensity: cfg.wingGlow ? 0.85 : 0
        });
        const wL = makeWing(cfg.wings, wSpan, wSpan * 0.58, wBone, wMem, -1, [0.12, 0.25, 0]);
        const wR = makeWing(cfg.wings, wSpan, wSpan * 0.58, wBone, wMem, 1, [0.12, -0.25, 0]);
        wL.position.set(-0.22 * w, torsoH * 0.82, -0.18 * w);
        wR.position.set(0.22 * w, torsoH * 0.82, -0.18 * w);
        torsoGroup.add(wL, wR); rig.leftWing = wL; rig.rightWing = wR;
      }

      if (cfg.tail && cfg.lowerBody !== 'serpent') {
        const t = makeChain(cfg.tailSegs || 5, 0.11 * w, 0.03 * w, 0.26 * h, cfg.tailColor ? mat(cfg.tailColor) : skin, {
          dir: [0, -0.15, -1], tip: cfg.tailTip || 'spade', tipMat: accent, spines: !!cfg.tailSpines, name: 'tail'
        });
        t.position.set(0, hipY + 0.08, -0.18 * w);
        rig.body.add(t); rig.tail = t;
      }

      if (cfg.floating) { rig.floating = true; rig.flyHeight = cfg.flyHeight || 0.35; }
      if (cfg.extraFn) cfg.extraFn(rig, torsoGroup, { skin, armor, cloth, accent, eyeM, w, h, hipY, torsoH });
      return finalize(rig, cfg.size || 'Medium');
    }

    /* ---- 3. SCULPTED QUADRUPED / MONSTROSITY / BEAST BUILDER (Sinuous Curved Shoulder Tentacles!) ---- */
    function buildQuadruped(cfg) {
      const rig = createRig(cfg.name);
      const quadTex = cfg.tex || (cfg.armorPlates || cfg.shell ? 'scalesLarge' : (cfg.dorsalFin ? 'skinSmooth' : 'fur'));
      const limbTex = quadTex === 'scalesLarge' ? 'scalesFine' : quadTex;
      const skin = mat(cfg.skinColor || 0x6b523b, {
        rough: cfg.rough !== undefined ? cfg.rough : 0.68, metal: cfg.metal || 0.06, tex: quadTex,
        emissive: cfg.emissive || 0x000000, emissiveIntensity: cfg.emissive ? 0.55 : 0
      });
      const limbSkin = mat(cfg.skinColor || 0x6b523b, {
        rough: cfg.rough !== undefined ? cfg.rough : 0.68, metal: cfg.metal || 0.06, tex: limbTex,
        emissive: cfg.emissive || 0x000000, emissiveIntensity: cfg.emissive ? 0.55 : 0
      });
      const accent = mat(cfg.accentColor || cfg.skinColor || 0x4a3828, {
        rough: 0.48, metal: cfg.accentMetal || 0.12, tex: cfg.shell || cfg.armorPlates ? 'chitin' : 'bone'
      });
      const eyeM = mat(cfg.eyeColor || 0xffcc22, { emissive: cfg.eyeColor || 0xffaa00, emissiveIntensity: 0.95, rough: 0.12, tex: 'none' });

      const bw = cfg.width || 1.0;
      const bl = cfg.length || 1.55;
      const legLen = cfg.legLen || 0.86;
      const bY = legLen + 0.18;

      add(rig.body, G.torsoQuad(), skin, [0, bY + 0.04, 0], [Math.PI / 2, 0, 0], [bw, bl * 0.68, bw * 0.98]);

      if (cfg.shell) {
        add(rig.body, G.domedShell(0.72 * bw), accent, [0, bY + 0.24, -0.05], null, [1.08, 0.72, 1.38]);
      }
      if (cfg.armorPlates) {
        for (let i = 0; i < 5; i++) {
          add(rig.body, G.torus(0.42 * bw, 0.08 * bw, 5, 11, Math.PI), accent, [0, bY + 0.12 * bw, (0.34 - i * 0.17) * bl]);
        }
      }
      if (cfg.dorsalFin) {
        const fin = cachedGeo('dorsal2_shark_fin', () => buildExtrude([[0, 0], [0.42, 0.08], [0.12, 0.78], [-0.36, 0]], 0.08, 0.02));
        add(rig.body, fin, accent, [0, bY + 0.38 * bw, 0.08], [0, Math.PI / 2, 0], [bw, bw, bw]);
      }

      const pairs = cfg.legPairs || 2;
      for (let p = 0; p < pairs; p++) {
        const z = bl * (0.36 - (p / Math.max(1, pairs - 1)) * 0.74);
        for (const sx of [-1, 1]) {
          const isFront = p === 0;
          const lg = makeLimb(legLen, 0.135 * bw, 0.088 * bw, limbSkin, {
            smoothLeg: true, end: cfg.footEnd || 'paw', clawMat: accent, haunch: p === pairs - 1,
            bendZ: isFront ? 0.08 : -0.10,
            restRot: isFront ? [0.22, 0, 0] : [0, 0, 0],
            name: `leg_${p}_${sx}`
          });
          lg.position.set(sx * 0.36 * bw, bY - 0.04, z);
          rig.body.add(lg);
          if (p === 0 && sx < 0) rig.leftArm = lg;
          else if (p === 0 && sx > 0) rig.rightArm = lg;
          else if (p === pairs - 1 && sx < 0) rig.leftLeg = lg;
          else if (p === pairs - 1 && sx > 0) rig.rightLeg = lg;
          else rig.extraLegs.push(lg);
        }
      }

      const neck = grp('neck');
      neck.position.set(0, bY + 0.16 * bw, bl * 0.42);
      const nMul = cfg.neckLen || 1;
      const nGeo = buildTaperTube([[0, -0.04, -0.06], [0, 0.24 * nMul, 0.18], [0, 0.42 * nMul, 0.32]], 0.28 * bw, 0.20 * bw, 7, 7);
      add(neck, nGeo, limbSkin);
      rig.body.add(neck); rig.neck = neck;

      const headCount = cfg.headCount || 1;
      for (let hi = 0; hi < headCount; hi++) {
        const hx = headCount > 1 ? (hi - (headCount - 1) * 0.5) * 0.50 * bw : 0;
        let hRes;
        if (cfg.headType === 'beak') {
          hRes = makeBeakedHead({ scale: (cfg.headScale || 0.82) * bw, skinMat: limbSkin, beakMat: accent, eyeMat: eyeM, earTufts: cfg.earTufts, crest: cfg.crest });
        } else if (cfg.headType === 'humanoid') {
          hRes = makeHumanoidHead({ scale: (cfg.headScale || 0.85) * bw, skinMat: mat(cfg.faceColor || 0xd4b08c), accentMat: accent, eyeMat: eyeM, helm: cfg.helm, hairMat: accent });
        } else {
          hRes = makeJawedHead({
            scale: (cfg.headScale || 0.78) * bw,
            skinMat: hi === 1 && cfg.secondHeadColor ? mat(cfg.secondHeadColor, { tex: limbTex }) : limbSkin,
            accentMat: accent, eyeMat: eyeM,
            hornMat: mat(cfg.hornColor || 0xd8cdb8, { rough: 0.34, tex: 'bone' }),
            hornStyle: (cfg.headHorns && cfg.headHorns[hi]) || cfg.hornStyle || 'ears',
            hornLen: cfg.hornLen || 0.78, snoutLen: cfg.snoutLen || 0.74
          });
        }
        hRes.head.position.set(hx, 0.42 * nMul, 0.34);
        neck.add(hRes.head);
        if (hi === 0) { rig.head = hRes.head; rig.jaw = hRes.jaw; } else rig.extraHeads.push(hRes.head);
      }

      if (cfg.wings) {
        const wSpan = cfg.wingSpan || 2.2;
        const wMem = mat(cfg.wingColor || cfg.accentColor || 0x886644, { rough: 0.60, tex: cfg.wings === 'feathered' ? 'feathers' : 'membrane', doubleSided: true });
        const wL = makeWing(cfg.wings, wSpan, wSpan * 0.55, limbSkin, wMem, -1, [0.15, 0.25, 0]);
        const wR = makeWing(cfg.wings, wSpan, wSpan * 0.55, limbSkin, wMem, 1, [0.15, -0.25, 0]);
        wL.position.set(-0.34 * bw, bY + 0.32 * bw, bl * 0.20);
        wR.position.set(0.34 * bw, bY + 0.32 * bw, bl * 0.20);
        rig.body.add(wL, wR); rig.leftWing = wL; rig.rightWing = wR;
      }

      if (cfg.tail !== false) {
        const tail = makeChain(cfg.tailSegs || 5, 0.15 * bw, 0.04 * bw, 0.28, limbSkin, {
          dir: [0, cfg.tailUp ? 0.25 : -0.12, -1], tip: cfg.tailTip || 'none', tipMat: accent, spines: !!cfg.tailSpines, name: 'tail'
        });
        tail.position.set(0, bY + 0.06, -bl * 0.44);
        rig.body.add(tail); rig.tail = tail;
      }

      if (cfg.shoulderTentacles) {
        // Sinuous sweeping S-curved whip tentacles ending in barbed pads (Displacer Beast — NO straight sticks!)
        const clawMat = mat(0xe6dfd0, { tex: 'bone' });
        for (const sx of [-1, 1]) {
          const pts = [
            [0, 0, 0],
            [sx * 0.38 * bw, 0.56 * bw, -0.14 * bl],
            [sx * 0.72 * bw, 0.96 * bw, 0.24 * bl],
            [sx * 0.44 * bw, 0.84 * bw, 0.72 * bl],
            [sx * 0.62 * bw, 0.58 * bw, 1.12 * bl]
          ];
          const tent = makeCurvedTentacle(pts, 0.095 * bw, 0.042 * bw, limbSkin, {
            tip: cfg.tentacleTip || 'pad', tipMat: accent, clawMat, rings: 5,
            name: sx < 0 ? 'tentacle_L' : 'tentacle_R'
          });
          tent.position.set(sx * 0.34 * bw, bY + 0.30 * bw, bl * 0.22);
          rig.body.add(tent); rig.tentacles.push(tent);
        }
      }

      if (cfg.extraFn) cfg.extraFn(rig, { skin, limbSkin, accent, eyeM, bw, bl, bY });
      return finalize(rig, cfg.size || 'Large');
    }

    /* ========================================================================
       AUTOMATIC RIG PIVOT SANITIZER + STATIC MESH MERGER (PURE VANILLA THREE)
       ======================================================================== */
    function sanitizeRigPivots(rig) {
      const driven = new Set();
      ['head', 'jaw', 'neck', 'leftArm', 'rightArm', 'leftWing', 'rightWing', 'tail'].forEach(k => {
        if (rig[k] && rig[k] !== rig.body) driven.add(rig[k]);
      });
      ['extraArms', 'tentacles', 'eyestalks', 'extraHeads'].forEach(k => {
        if (Array.isArray(rig[k])) rig[k].forEach(n => { if (n && n !== rig.body) driven.add(n); });
      });

      driven.forEach(node => {
        if (!node.parent) return;
        const r = node.rotation;
        if (Math.abs(r.x) > 0.001 || Math.abs(r.y) > 0.001 || Math.abs(r.z) > 0.001) {
          const holder = grp((node.name || 'part') + '_rest');
          holder.position.copy(node.position);
          holder.rotation.copy(node.rotation);
          holder.scale.copy(node.scale);
          const parent = node.parent;
          parent.remove(node);
          node.position.set(0, 0, 0);
          node.rotation.set(0, 0, 0);
          node.scale.set(1, 1, 1);
          holder.add(node);
          parent.add(holder);
        }
      });
    }

    function mergeBufferGeometries(geos) {
      let totalVerts = 0;
      let totalIndices = 0;
      let anyColor = false;
      const prepared = [];

      for (let i = 0; i < geos.length; i++) {
        const g = geos[i];
        const pos = g.attributes.position;
        if (!pos || pos.count === 0) continue;
        if (g.attributes.color) anyColor = true;
        const idx = g.index;
        totalVerts += pos.count;
        totalIndices += idx ? idx.count : pos.count;
        prepared.push(g);
      }
      if (prepared.length === 0) return null;

      const outPos = new Float32Array(totalVerts * 3);
      const outNorm = new Float32Array(totalVerts * 3);
      const outUv = new Float32Array(totalVerts * 2);
      const outCol = anyColor ? new Float32Array(totalVerts * 3) : null;
      const outIdx = totalVerts > 65535 ? new Uint32Array(totalIndices) : new Uint16Array(totalIndices);

      let vOff = 0;
      let iOff = 0;
      for (let k = 0; k < prepared.length; k++) {
        const g = prepared[k];
        const pos = g.attributes.position;
        let norm = g.attributes.normal;
        if (!norm) { g.computeVertexNormals(); norm = g.attributes.normal; }
        const uv = g.attributes.uv;
        const col = g.attributes.color;
        const n = pos.count;

        outPos.set(pos.array, vOff * 3);
        if (norm) outNorm.set(norm.array, vOff * 3);
        if (uv) outUv.set(uv.array, vOff * 2);
        if (anyColor) {
          if (col) outCol.set(col.array, vOff * 3);
          else for (let j = 0; j < n * 3; j++) outCol[vOff * 3 + j] = 1.0;
        }
        if (g.index) {
          const ia = g.index.array;
          for (let j = 0; j < ia.length; j++) outIdx[iOff++] = ia[j] + vOff;
        } else {
          for (let j = 0; j < n; j++) outIdx[iOff++] = j + vOff;
        }
        vOff += n;
      }

      const merged = new THREE.BufferGeometry();
      merged.setAttribute('position', new THREE.BufferAttribute(outPos, 3));
      merged.setAttribute('normal', new THREE.BufferAttribute(outNorm, 3));
      merged.setAttribute('uv', new THREE.BufferAttribute(outUv, 2));
      if (anyColor) merged.setAttribute('color', new THREE.BufferAttribute(outCol, 3));
      merged.setIndex(new THREE.BufferAttribute(outIdx, 1));
      return merged;
    }

    function flipGeometryWinding(g) {
      if (g.index) {
        const ia = g.index.array;
        for (let t = 0; t < ia.length; t += 3) {
          const tmp = ia[t + 1]; ia[t + 1] = ia[t + 2]; ia[t + 2] = tmp;
        }
      } else if (g.attributes.position) {
        // Flip non-indexed triangle winding (e.g., mirrored ExtrudeGeometry)
        const attrs = ['position', 'normal', 'uv', 'color'];
        const count = g.attributes.position.count;
        attrs.forEach(name => {
          const a = g.attributes[name];
          if (!a) return;
          const sz = a.itemSize;
          for (let t = 0; t < count; t += 3) {
            for (let c = 0; c < sz; c++) {
              const i1 = (t + 1) * sz + c, i2 = (t + 2) * sz + c;
              const tmp = a.array[i1]; a.array[i1] = a.array[i2]; a.array[i2] = tmp;
            }
          }
        });
      }
      g.computeVertexNormals();
    }

    /* ---- Isometric World-Space UV Normalization (1:1 Square Texels on Spheres, Lathes, Pauldrons, Helms & Limbs!) ---- */
    function normalizeIsometricUVs(geo, density = 0.85) {
      const pos = geo.attributes.position;
      const uv = geo.attributes.uv;
      if (!pos || !uv) return;
      const idx = geo.index;
      const triCount = idx ? Math.floor(idx.count / 3) : Math.floor(pos.count / 3);
      if (triCount === 0) return;

      let wSumU = 0, wSumV = 0, areaSum = 0;
      const ax = new THREE.Vector3(), bx = new THREE.Vector3(), cx = new THREE.Vector3();
      const e1 = new THREE.Vector3(), e2 = new THREE.Vector3();
      const tu = new THREE.Vector3(), tv = new THREE.Vector3(), cr = new THREE.Vector3();

      for (let t = 0; t < triCount; t++) {
        const i0 = idx ? idx.getX(t * 3) : t * 3;
        const i1 = idx ? idx.getX(t * 3 + 1) : t * 3 + 1;
        const i2 = idx ? idx.getX(t * 3 + 2) : t * 3 + 2;
        ax.fromBufferAttribute(pos, i0);
        bx.fromBufferAttribute(pos, i1);
        cx.fromBufferAttribute(pos, i2);
        e1.subVectors(bx, ax);
        e2.subVectors(cx, ax);
        cr.crossVectors(e1, e2);
        const area = cr.length() * 0.5;
        if (area < 1e-7) continue;

        const u0 = uv.getX(i0), v0 = uv.getY(i0);
        const du1 = uv.getX(i1) - u0, dv1 = uv.getY(i1) - v0;
        const du2 = uv.getX(i2) - u0, dv2 = uv.getY(i2) - v0;
        const det = du1 * dv2 - du2 * dv1;
        if (Math.abs(det) < 1e-7) continue;

        const inv = 1 / det;
        tu.set((e1.x * dv2 - e2.x * dv1) * inv, (e1.y * dv2 - e2.y * dv1) * inv, (e1.z * dv2 - e2.z * dv1) * inv);
        tv.set((e2.x * du1 - e1.x * du2) * inv, (e2.y * du1 - e1.y * du2) * inv, (e2.z * du1 - e1.z * du2) * inv);
        const su = tu.length(), sv = tv.length();
        if (isFinite(su) && isFinite(sv) && su > 1e-4 && sv > 1e-4 && su < 100 && sv < 100) {
          wSumU += su * area;
          wSumV += sv * area;
          areaSum += area;
        }
      }
      if (areaSum < 1e-6) return;
      const avgU = wSumU / areaSum;
      const avgV = wSumV / areaSum;
      // Round kU to nearest integer >= 1 so periodic seams (spheres, helms, limbs, lathes) stay seamless,
      // and match kV strictly by (avgV / avgU) so every surface texel & bump grain is 1:1 SQUARE!
      const kU = Math.max(1, Math.min(8, Math.round(avgU * density)));
      const kV = Math.max(0.18, Math.min(8, kU * (avgV / avgU)));

      for (let i = 0; i < uv.count; i++) {
        uv.setXY(i, uv.getX(i) * kU, uv.getY(i) * kV);
      }
      uv.needsUpdate = true;
    }

    function mergeStaticRigMeshes(rig) {
      const pivotSet = new Set([rig.root, rig.body]);
      const addNode = (n, keepJoints = false) => {
        if (!n) return;
        pivotSet.add(n);
        if (keepJoints && n.userData && Array.isArray(n.userData.joints)) {
          n.userData.joints.forEach(j => pivotSet.add(j));
        }
      };
      ['head', 'jaw', 'neck', 'leftArm', 'rightArm', 'leftLeg', 'rightLeg', 'leftWing', 'rightWing'].forEach(k => addNode(rig[k], false));
      addNode(rig.tail, true);
      ['extraArms', 'tentacles', 'eyestalks', 'extraHeads', 'animatedParts'].forEach(k => {
        if (Array.isArray(rig[k])) rig[k].forEach(n => addNode(n, false));
      });

      rig.root.updateMatrixWorld(true);
      const invPivotMat = new THREE.Matrix4();
      const relMat = new THREE.Matrix4();

      pivotSet.forEach(pivot => {
        if (pivot === rig.root) return;
        const buckets = new Map();
        const walk = (node) => {
          for (let i = 0; i < node.children.length; i++) {
            const ch = node.children[i];
            if (pivotSet.has(ch)) continue;
            if (ch.isMesh && ch.geometry && ch.material && !Array.isArray(ch.material)) {
              let list = buckets.get(ch.material);
              if (!list) { list = []; buckets.set(ch.material, list); }
              list.push(ch);
            }
            if (ch.children && ch.children.length > 0) walk(ch);
          }
        };
        walk(pivot);

        invPivotMat.copy(pivot.matrixWorld).invert();
        buckets.forEach((meshes, material) => {
          const texKind = material && material.userData && material.userData.texKind;
          const needsIsoUV = !!(material && (material.map || material.bumpMap) && texKind && texKind !== 'none');
          const uvDensity = texKind === 'scalesLarge' ? 0.65 : (texKind === 'cloth' ? 1.15 : (texKind === 'scalesFine' ? 1.25 : 0.85));

          if (meshes.length === 1) {
            if (needsIsoUV) {
              const m = meshes[0];
              const g = m.geometry.clone();
              // Compute aspect using mesh's world scale without baking translation
              relMat.multiplyMatrices(invPivotMat, m.matrixWorld);
              const gTmp = g.clone();
              gTmp.applyMatrix4(relMat);
              normalizeIsometricUVs(gTmp, uvDensity);
              if (gTmp.attributes.uv) g.setAttribute('uv', gTmp.attributes.uv.clone());
              gTmp.dispose();
              m.geometry = g;
            }
            return;
          }
          const transformed = [];
          let castSh = false, recvSh = false;
          for (let i = 0; i < meshes.length; i++) {
            const m = meshes[i];
            if (m.castShadow) castSh = true;
            if (m.receiveShadow) recvSh = true;
            const g = m.geometry.clone();
            relMat.multiplyMatrices(invPivotMat, m.matrixWorld);
            g.applyMatrix4(relMat);
            if (relMat.determinant() < 0) flipGeometryWinding(g);
            if (needsIsoUV) normalizeIsometricUVs(g, uvDensity);
            transformed.push(g);
            if (m.parent) m.parent.remove(m);
          }
          const mergedGeo = mergeBufferGeometries(transformed);
          transformed.forEach(g => g.dispose());
          if (mergedGeo) {
            let finalMat = material;
            if (mergedGeo.attributes.color && !material.vertexColors) {
              const c = material.clone();
              c.vertexColors = true;
              c.userData = Object.assign({}, material.userData);
              if (c.color) c.userData.origColor = c.color.clone();
              if (c.emissive) c.userData.origEmissive = c.emissive.clone();
              finalMat = c;
            }
            const mergedMesh = new THREE.Mesh(mergedGeo, finalMat);
            mergedMesh.castShadow = castSh;
            mergedMesh.receiveShadow = recvSh;
            mergedMesh.name = (pivot.name || 'part') + '_merged';
            pivot.add(mergedMesh);
          }
        });
      });
    }

    /* ---- 4. FINALIZE: Sanitize Pivots, Merge Static Meshes, Auto-Ground & Normalize ---- */
    function finalize(rig, sizeCategory) {
      rig.sizeCategory = sizeCategory || 'Medium';
      sanitizeRigPivots(rig);
      mergeStaticRigMeshes(rig);

      rig.root.updateMatrixWorld(true);
      const box = new THREE.Box3().setFromObject(rig.root);
      const size = new THREE.Vector3();
      const center = new THREE.Vector3();
      box.getSize(size);
      box.getCenter(center);

      // Prevent flat/wide creatures (oozes, snakes, spiders) from ballooning wider than dragons!
      const horizMax = Math.max(size.x, size.z);
      const isLowWide = size.y < horizMax * 0.58;
      const maxDim = isLowWide
        ? Math.max(size.y, horizMax * 0.96, 0.01)
        : Math.max(size.y, size.x * 0.72, size.z * 0.72, 0.01);
      const targetH = SIZE_TARGET_HEIGHT[rig.sizeCategory] || 1.92;
      const scaleFactor = targetH / maxDim;

      rig.body.scale.multiplyScalar(scaleFactor);
      rig.root.updateMatrixWorld(true);
      const box2 = new THREE.Box3().setFromObject(rig.root);
      const center2 = new THREE.Vector3();
      const size2 = new THREE.Vector3();
      box2.getCenter(center2);
      box2.getSize(size2);

      rig.body.position.x -= center2.x;
      rig.body.position.z -= center2.z;
      const lift = rig.floating ? (rig.flyHeight || 0.45) : 0;
      rig.body.position.y -= (box2.min.y - lift);

      rig.baseBodyPos = rig.body.position.clone();
      rig.height = size2.y + lift;
      rig.radius = Math.max(size2.x, size2.z) * 0.5;
      rig.root.userData.rig = rig;
      return rig.root;
    }

    return {
      THREE, G, mat, grp, add,
      paintVerts,
      getTextureStats,
      taperTube: buildTaperTube,
      lathe: buildLathe,
      sculptedSphere: buildSculptedSphere,
      extrudeShape: buildExtrude,
      webMembrane: buildWebMembrane,
      addDetailedEye,
      addCurvedHorn,
      addToothRow,
      addBrowRidge,
      addSpinesAlongCurve,
      makeCurvedTentacle,
      createRig, makeLimb, makeChain, makeWing,
      makeJawedHead, makeBeakedHead, makeHumanoidHead, addCrown, makeWeapon,
      buildDragon, buildHumanoid, buildQuadruped, finalize
    };
  }

  global.ThreeKit = { createKit, SIZE_TARGET_HEIGHT };
  global.MONSTER_MODELS = global.MONSTER_MODELS || {};
})(window);
