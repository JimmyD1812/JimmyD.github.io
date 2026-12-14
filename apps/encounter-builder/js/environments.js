/* ============================================================================
   HIGH-CRAFT PROCEDURAL 3D ENVIRONMENTS, SKY DOME, LIGHTING & WEATHER
   Pass 2 Upgrade:
   - Shared/cached procedural CanvasTextures for every ground surface & prop
     (dungeon stone blocks, tavern timber planks, forest moss, wind-rippled
     desert sand, mountain slate, swamp mud, tree bark, animated rippling water).
   - Shared geometries/materials + THREE.InstancedMesh for repeated props
     (dramatically reducing WebGL draw calls across all 8 environments).
   - Vivid 3-stop gradient sky dome (zenith -> mid -> horizon glow) + distant
     layered horizon backdrop silhouettes for real depth.
   - Animated UV-scrolling rippling water in Swamp & Cave.
   - Sculpted roaring Tavern Fireplace (stone chimney, oak mantel, iron grate,
     charred logs, glowing ember bed, animated fire tongues, iron cauldron).
   - High-contrast lighting tuned across all 4 moods so monsters always read.
   ============================================================================ */
(function (global) {
  'use strict';

  const ENVIRONMENTS = [
    { id: 'forest',   label: 'Ancient Forest' },
    { id: 'swamp',    label: 'Misty Swamp' },
    { id: 'dungeon',  label: 'Dungeon / Crypt' },
    { id: 'cave',     label: 'Underdark Cave' },
    { id: 'tavern',   label: 'Tavern Interior' },
    { id: 'mountain', label: 'Mountain Pass' },
    { id: 'desert',   label: 'Sun-Bleached Desert' },
    { id: 'void',     label: 'Arcane Void Stage' }
  ];

  const LIGHTING_MOODS = {
    day:      { skyTop: 0x1e5cb3, skyMid: 0x62a8e2, skyHor: 0xe2f2ff, fog: 0x86aac4, hemiSky: 0xeaf4ff, hemiGnd: 0x483e2e, hemiInt: 1.08, keyCol: 0xfff6e0, keyInt: 1.50, rimCol: 0x98ccff, rimInt: 0.80, torchMul: 0.42, stars: 0.0, celestialCol: 0xfff8cc },
    dusk:     { skyTop: 0x161032, skyMid: 0x5a2848, skyHor: 0xe46b38, fog: 0x4c2838, hemiSky: 0xffa878, hemiGnd: 0x2a1c2c, hemiInt: 0.84, keyCol: 0xff9254, keyInt: 1.32, rimCol: 0x8e72ee, rimInt: 0.96, torchMul: 1.05, stars: 0.40, celestialCol: 0xff8844 },
    night:    { skyTop: 0x040814, skyMid: 0x0f1d3a, skyHor: 0x264470, fog: 0x101c32, hemiSky: 0x6288cc, hemiGnd: 0x141a28, hemiInt: 0.68, keyCol: 0x9cc6ff, keyInt: 1.12, rimCol: 0x68a4ff, rimInt: 1.12, torchMul: 1.45, stars: 0.96, celestialCol: 0xdceeff },
    torchlit: { skyTop: 0x08060a, skyMid: 0x1c1210, skyHor: 0x482414, fog: 0x1e130e, hemiSky: 0xb87a44, hemiGnd: 0x22140e, hemiInt: 0.68, keyCol: 0xffb25e, keyInt: 1.28, rimCol: 0x7098dd, rimInt: 0.94, torchMul: 1.65, stars: 0.22, celestialCol: 0xffaa44 }
  };

  function createEnvironmentSystem(THREE, scene) {
    const envRoot = new THREE.Group();
    envRoot.name = 'environment_root';
    scene.add(envRoot);

    const weatherRoot = new THREE.Group();
    weatherRoot.name = 'weather_root';
    scene.add(weatherRoot);

    /* ---- Shared / Cached Procedural CanvasTextures for Environments ---- */
    const envTexCache = new Map();
    const envGeoCache = new Map();
    const envMatCache = new Map();

    function seededRng(seed) {
      let s = seed >>> 0;
      return () => { s = (s * 1664525 + 1013904223) >>> 0; return s / 4294967296; };
    }

    function makeEnvTex(key, size, drawFn, repX = 8, repY = 8) {
      if (envTexCache.has(key)) return envTexCache.get(key);
      const cv = document.createElement('canvas');
      cv.width = size; cv.height = size;
      const ctx = cv.getContext('2d');
      drawFn(ctx, size);
      const tex = new THREE.CanvasTexture(cv);
      tex.wrapS = THREE.RepeatWrapping;
      tex.wrapT = THREE.RepeatWrapping;
      tex.repeat.set(repX, repY);
      tex.needsUpdate = true;
      envTexCache.set(key, tex);
      return tex;
    }

    function cachedGeo(key, fn) {
      let g = envGeoCache.get(key);
      if (!g) { g = fn(); envGeoCache.set(key, g); }
      return g;
    }

    function getGroundTextures(kind) {
      const S = 256;
      const rng = seededRng(kind.split('').reduce((a, c) => a * 37 + c.charCodeAt(0), 23));

      if (kind === 'dungeonStone') {
        const S5 = 512;
        const draw = (ctx, bump) => {
          ctx.fillStyle = bump ? '#242424' : '#24222b';
          ctx.fillRect(0, 0, S5, S5);
          // Irregular multi-scale hand-laid flagstone rows (breaks visible tiling!)
          const rowHeights = [72, 92, 64, 86, 70, 68, 60];
          let y = 0;
          rowHeights.forEach((rh, rIdx) => {
            let x = (rIdx % 2) ? -34 : 0;
            while (x < S5 + 20) {
              const rw = 58 + Math.floor(rng() * 68);
              const v = Math.floor((rng() - 0.5) * 34);
              const warm = Math.floor((rng() - 0.5) * 14);
              ctx.fillStyle = bump
                ? `rgb(${168 + v},${168 + v},${168 + v})`
                : `rgb(${136 + v + warm},${132 + v},${144 + v - warm})`;
              ctx.fillRect(x + 3, y + 3, rw - 6, rh - 6);
              ctx.strokeStyle = bump ? '#c8c8c8' : 'rgba(210,206,220,0.16)';
              ctx.lineWidth = 1.8;
              ctx.strokeRect(x + 4, y + 4, rw - 8, rh - 8);
              x += rw;
            }
            y += rh;
          });
          // Macro weathering blotches, damp dust patches & mortar cracks
          for (let i = 0; i < 420; i++) {
            const v = Math.floor(rng() * 120 + 55);
            ctx.fillStyle = `rgba(${v},${v},${v},0.14)`;
            ctx.beginPath(); ctx.arc(rng() * S5, rng() * S5, 4 + rng() * 22, 0, Math.PI * 2); ctx.fill();
          }
          ctx.strokeStyle = bump ? 'rgba(18,18,18,0.65)' : 'rgba(28,24,32,0.42)';
          for (let c = 0; c < 24; c++) {
            let cx = rng() * S5, cy = rng() * S5;
            ctx.lineWidth = 1.2;
            ctx.beginPath(); ctx.moveTo(cx, cy);
            for (let s = 0; s < 4; s++) { cx += (rng() - 0.5) * 44; cy += (rng() - 0.5) * 44; ctx.lineTo(cx, cy); }
            ctx.stroke();
          }
        };
        return {
          map: makeEnvTex('g_dstone2_c', S5, c => draw(c, false), 5.5, 5.5),
          bump: makeEnvTex('g_dstone2_b', S5, c => draw(c, true), 5.5, 5.5),
          bumpScale: 0.11
        };
      }

      if (kind === 'tavernRug') {
        const drawRug = (ctx, bump) => {
          ctx.fillStyle = bump ? '#787878' : '#4a1216';
          ctx.fillRect(0, 0, S, S);
          // Deep indigo-charcoal outer border & antique gold filigree frame
          ctx.strokeStyle = bump ? '#9e9e9e' : '#1f2638';
          ctx.lineWidth = 28;
          ctx.strokeRect(16, 16, S - 32, S - 32);
          ctx.strokeStyle = bump ? '#d0d0d0' : '#b88a34';
          ctx.lineWidth = 5;
          ctx.strokeRect(32, 32, S - 64, S - 64);
          ctx.strokeRect(44, 44, S - 88, S - 88);
          // Central woven medallion diamond
          ctx.fillStyle = bump ? '#969696' : '#24283c';
          ctx.beginPath();
          ctx.moveTo(S * 0.5, 62); ctx.lineTo(S - 62, S * 0.5);
          ctx.lineTo(S * 0.5, S - 62); ctx.lineTo(62, S * 0.5);
          ctx.closePath(); ctx.fill();
          ctx.strokeStyle = bump ? '#d8d8d8' : '#c6983e';
          ctx.lineWidth = 4; ctx.stroke();
          // Fine woven wool warp/weft grain
          for (let i = 0; i < S; i += 3) {
            ctx.fillStyle = bump ? 'rgba(220,220,220,0.18)' : 'rgba(255,240,210,0.06)';
            ctx.fillRect(i, 0, 1, S);
            ctx.fillStyle = bump ? 'rgba(40,40,40,0.20)' : 'rgba(15,8,8,0.12)';
            ctx.fillRect(0, i, S, 1);
          }
        };
        return {
          map: makeEnvTex('g_trug_c', S, c => drawRug(c, false), 1, 1),
          bump: makeEnvTex('g_trug_b', S, c => drawRug(c, true), 1, 1),
          bumpScale: 0.04
        };
      }

      if (kind === 'tavernPlanks') {
        const draw = (ctx, bump) => {
          ctx.fillStyle = bump ? '#1c1c1c' : '#22120a';
          ctx.fillRect(0, 0, S, S);
          const planks = 5;
          const ph = S / planks;
          for (let p = 0; p < planks; p++) {
            const y = p * ph;
            const v = Math.floor((rng() - 0.5) * 28);
            ctx.fillStyle = bump
              ? `rgb(${165 + v},${165 + v},${165 + v})`
              : `rgb(${132 + v},${86 + Math.floor(v * 0.65)},${50 + Math.floor(v * 0.45)})`;
            ctx.fillRect(0, y + 2, S, ph - 4);
            for (let g = 0; g < 18; g++) {
              const gy = y + 3 + rng() * (ph - 6);
              ctx.fillStyle = bump ? 'rgba(85,85,85,0.34)' : 'rgba(42,22,10,0.28)';
              ctx.fillRect(0, gy, S, 1.5);
            }
            const jx = ((p * 97 + 40) % S);
            ctx.fillStyle = bump ? '#181818' : '#1a0e06';
            ctx.fillRect(jx, y, 3, ph);
            ctx.fillStyle = bump ? '#f0f0f0' : '#26262c';
            ctx.beginPath(); ctx.arc(jx + 9, y + 9, 2.2, 0, Math.PI * 2); ctx.fill();
            ctx.beginPath(); ctx.arc(jx + 9, y + ph - 9, 2.2, 0, Math.PI * 2); ctx.fill();
          }
        };
        return {
          map: makeEnvTex('g_plank2_c', S, c => draw(c, false), 4.5, 4.5),
          bump: makeEnvTex('g_plank2_b', S, c => draw(c, true), 4.5, 4.5),
          bumpScale: 0.11
        };
      }

      if (kind === 'desertSand') {
        const draw = (ctx, bump) => {
          ctx.fillStyle = bump ? '#808080' : '#dcd0b4';
          ctx.fillRect(0, 0, S, S);
          // Wind-sculpted sand ripples
          for (let y = 0; y < S; y += 2) {
            const wave = Math.sin((y / S) * Math.PI * 12) * 32 + Math.sin((y / S) * Math.PI * 24 + 1.2) * 10;
            const v = Math.max(20, Math.min(245, Math.floor((bump ? 128 : 206) + wave)));
            ctx.fillStyle = `rgb(${v},${v},${v})`;
            ctx.fillRect(0, y, S, 2);
          }
          // Fine wind-blown grit speckles
          for (let i = 0; i < 400; i++) {
            ctx.fillStyle = rng() > 0.5 ? 'rgba(255,248,225,0.25)' : 'rgba(130,96,52,0.22)';
            ctx.fillRect(rng() * S, rng() * S, 2, 2);
          }
        };
        return {
          map: makeEnvTex('g_sand_c', S, c => draw(c, false), 9, 9),
          bump: makeEnvTex('g_sand_b', S, c => draw(c, true), 9, 9),
          bumpScale: 0.12
        };
      }

      if (kind === 'forestMoss' || kind === 'swampMud') {
        const isSwamp = kind === 'swampMud';
        const draw = (ctx, bump) => {
          ctx.fillStyle = bump ? '#767676' : (isSwamp ? '#a8b09c' : '#bcc8a8');
          ctx.fillRect(0, 0, S, S);
          for (let i = 0; i < 520; i++) {
            const x = rng() * S, y = rng() * S, r = 3 + rng() * 14;
            const hi = rng() > 0.45;
            ctx.fillStyle = bump
              ? (hi ? 'rgba(210,210,210,0.24)' : 'rgba(35,35,35,0.24)')
              : (hi ? 'rgba(220,242,188,0.26)' : (isSwamp ? 'rgba(58,64,48,0.30)' : 'rgba(84,96,62,0.26)'));
            ctx.beginPath(); ctx.arc(x, y, r, 0, Math.PI * 2); ctx.fill();
          }
          // Fallen twigs / grass blades
          ctx.strokeStyle = bump ? 'rgba(235,235,235,0.4)' : 'rgba(72,62,42,0.34)';
          for (let i = 0; i < 120; i++) {
            const x = rng() * S, y = rng() * S, a = rng() * Math.PI * 2;
            ctx.lineWidth = 1.2;
            ctx.beginPath(); ctx.moveTo(x, y); ctx.lineTo(x + Math.cos(a) * 12, y + Math.sin(a) * 12); ctx.stroke();
          }
        };
        return {
          map: makeEnvTex(`g_${kind}_c`, S, c => draw(c, false), 10, 10),
          bump: makeEnvTex(`g_${kind}_b`, S, c => draw(c, true), 10, 10),
          bumpScale: 0.10
        };
      }

      if (kind === 'waterWave') {
        const draw = (ctx, bump) => {
          ctx.fillStyle = bump ? '#787878' : '#a8d0cc';
          ctx.fillRect(0, 0, S, S);
          for (let i = 0; i < 42; i++) {
            const cx = rng() * S, cy = rng() * S, rx = 14 + rng() * 34, ry = 6 + rng() * 14;
            ctx.strokeStyle = bump ? 'rgba(240,240,240,0.48)' : 'rgba(230,255,248,0.32)';
            ctx.lineWidth = 2.2;
            ctx.beginPath(); ctx.ellipse(cx, cy, rx, ry, 0, 0, Math.PI * 2); ctx.stroke();
          }
        };
        return {
          map: makeEnvTex('g_water_c', S, c => draw(c, false), 6, 6),
          bump: makeEnvTex('g_water_b', S, c => draw(c, true), 6, 6),
          bumpScale: 0.12
        };
      }

      // Default: 'mountainRock' / 'caveStone'
      const drawRock = (ctx, bump) => {
        ctx.fillStyle = bump ? '#787878' : '#c8ccd2';
        ctx.fillRect(0, 0, S, S);
        for (let i = 0; i < 380; i++) {
          const v = Math.floor(bump ? (45 + rng() * 165) : (145 + rng() * 95));
          ctx.fillStyle = `rgba(${v},${v},${v},0.28)`;
          ctx.beginPath(); ctx.arc(rng() * S, rng() * S, 4 + rng() * 16, 0, Math.PI * 2); ctx.fill();
        }
        ctx.strokeStyle = bump ? 'rgba(18,18,18,0.72)' : 'rgba(52,54,62,0.45)';
        for (let c = 0; c < 20; c++) {
          let x = rng() * S, y = rng() * S;
          ctx.lineWidth = 1.4;
          ctx.beginPath(); ctx.moveTo(x, y);
          for (let s = 0; s < 5; s++) { x += (rng() - 0.5) * 38; y += (rng() - 0.5) * 38; ctx.lineTo(x, y); }
          ctx.stroke();
        }
      };
      return {
        map: makeEnvTex('g_rock_c', S, c => drawRock(c, false), 10, 10),
        bump: makeEnvTex('g_rock_b', S, c => drawRock(c, true), 10, 10),
        bumpScale: 0.14
      };
    }

    function getBarkTexture() {
      return makeEnvTex('env_bark', 128, (ctx, S) => {
        ctx.fillStyle = '#807870';
        ctx.fillRect(0, 0, S, S);
        const rng = seededRng(909);
        for (let x = 0; x < S; x += 3) {
          const v = 100 + Math.floor(rng() * 85);
          ctx.fillStyle = `rgb(${v},${v - 4},${v - 8})`;
          ctx.fillRect(x, 0, 3, S);
        }
        for (let i = 0; i < 60; i++) {
          ctx.fillStyle = 'rgba(35,28,22,0.45)';
          ctx.fillRect(rng() * S, rng() * S, 2, 18 + rng() * 30);
        }
      }, 2, 4);
    }

    /* ---- Vivid 3-Stop Gradient Sky Dome + Starfield + Celestial Disc ---- */
    const skyGeo = new THREE.SphereGeometry(62, 24, 16);
    const skyColors = new Float32Array(skyGeo.attributes.position.count * 3);
    skyGeo.setAttribute('color', new THREE.BufferAttribute(skyColors, 3));
    const skyMat = new THREE.MeshBasicMaterial({ vertexColors: true, side: THREE.BackSide, fog: false, depthWrite: false });
    const skyDome = new THREE.Mesh(skyGeo, skyMat);
    skyDome.renderOrder = -10;
    scene.add(skyDome);

    const starCount = 260;
    const starPos = new Float32Array(starCount * 3);
    for (let i = 0; i < starCount; i++) {
      const theta = Math.random() * Math.PI * 2;
      const phi = Math.acos(0.14 + Math.random() * 0.84);
      const r = 58;
      starPos[i * 3] = r * Math.sin(phi) * Math.cos(theta);
      starPos[i * 3 + 1] = r * Math.cos(phi);
      starPos[i * 3 + 2] = r * Math.sin(phi) * Math.sin(theta);
    }
    const starGeo = new THREE.BufferGeometry();
    starGeo.setAttribute('position', new THREE.BufferAttribute(starPos, 3));
    const starMat = new THREE.PointsMaterial({ color: 0xeaf4ff, size: 0.42, transparent: true, opacity: 0.5, fog: false });
    const starField = new THREE.Points(starGeo, starMat);
    scene.add(starField);

    const celestialMat = new THREE.MeshBasicMaterial({ color: 0xfff0cc, fog: false, transparent: true, opacity: 0.92 });
    const celestialOrb = new THREE.Mesh(new THREE.SphereGeometry(2.5, 14, 10), celestialMat);
    celestialOrb.position.set(-16, 19, -46);
    scene.add(celestialOrb);

    /* ---- Cinematic High-Readability 4-Point + Spotlight Lighting Rig ---- */
    const hemiLight = new THREE.HemisphereLight(0xb87a44, 0x22140e, 0.72);
    const keyLight = new THREE.DirectionalLight(0xffb25e, 1.28);
    keyLight.position.set(9, 16, 11);
    keyLight.castShadow = true;
    keyLight.shadow.mapSize.width = 1024;
    keyLight.shadow.mapSize.height = 1024;
    keyLight.shadow.camera.near = 1;
    keyLight.shadow.camera.far = 48;
    keyLight.shadow.camera.left = -15;
    keyLight.shadow.camera.right = 15;
    keyLight.shadow.camera.top = 15;
    keyLight.shadow.camera.bottom = -15;
    keyLight.shadow.bias = -0.0006;

    const rimLight = new THREE.DirectionalLight(0x7098dd, 0.96);
    rimLight.position.set(-10, 9, -12);

    const fillLight = new THREE.PointLight(0xffb866, 0.62, 30);
    fillLight.position.set(0, 6.8, 9.5);

    const turnSpot = new THREE.SpotLight(0xffe090, 0, 34, Math.PI * 0.24, 0.65, 1);
    turnSpot.position.set(0, 15, 5);
    turnSpot.target.position.set(0, 0, 0);
    scene.add(hemiLight, keyLight, rimLight, fillLight, turnSpot, turnSpot.target);

    scene.fog = new THREE.FogExp2(0x1e130e, 0.022);
    scene.background = new THREE.Color(0x08060a);

    let currentEnvId = '';
    let currentLighting = 'torchlit';
    let currentWeather = 'none';
    let torchLights = [];
    let torchFlames = [];
    let moteInstanced = null;
    let moteData = [];
    let weatherParticles = null;
    let fogBillows = [];
    let weatherKind = 'none';
    let waterPlane = null;
    let waterTexPair = null;
    let voidRings = [];
    let floatShardsInst = null;
    let floatShardData = [];
    let spotTargetIntensity = 0;
    let occluderInstList = []; // { inst, items: [{ pos, rot, scl, radius, visScale }] }
    let occluderMeshList = []; // { mesh, x, z, radius }
    let lastOcclFrame = -1;

    // Dynamic per-frame camera-occlusion hook (runs BEFORE environment props draw via Three.js onBeforeRender — zero player.js edits!)
    const occlGeo = new THREE.BufferGeometry();
    occlGeo.setAttribute('position', new THREE.Float32BufferAttribute([0, 0, 0, 0, 0, 0, 0, 0, 0], 3));
    const occlMat = new THREE.MeshBasicMaterial({ colorWrite: false, depthWrite: false });
    const occlHook = new THREE.Mesh(occlGeo, occlMat);
    occlHook.frustumCulled = false;
    occlHook.renderOrder = -999;
    occlHook.name = 'env_occlusion_controller';
    occlHook.onBeforeRender = (renderer, _scn, cam) => {
      if (!cam || !renderer || renderer.info.render.frame === lastOcclFrame) return;
      lastOcclFrame = renderer.info.render.frame;
      // Compute stage-center -> camera sightline vector & frustum keep-clear corridor
      const sx = 0, sz = -0.5;
      const cx = cam.position.x, cz = cam.position.z;
      const vx = cx - sx, vz = cz - sz;
      const camDist = Math.hypot(vx, vz);
      if (camDist < 1.5) return;
      const dx = vx / camDist, dz = vz / camDist;

      function isOccludingPoint(px, pz, r) {
        const rx = px - sx, rz = pz - sz;
        const proj = rx * dx + rz * dz;
        const perp = Math.abs(rx * dz - rz * dx);
        const distToCam = Math.hypot(px - cx, pz - cz);
        // Immediate camera near-plane keep-clear sphere OR widening FOV sightline corridor between stage & camera
        return (distToCam < r + 4.4) || (proj > 1.0 && proj < camDist + r + 3.2 && perp < r + 3.6 + 0.22 * proj);
      }

      // Smoothly retract any peripheral InstancedMesh prop (trees, canopies, pillars, stalagmites, posts, peaks, shards)
      for (let g = 0; g < occluderInstList.length; g++) {
        const grp = occluderInstList[g];
        let dirty = false;
        for (let i = 0; i < grp.items.length; i++) {
          const it = grp.items[i];
          const px = it.pos[0], pz = it.pos[2];
          const r = it.radius || 1.6;
          const distToCam = Math.hypot(px - cx, pz - cz);
          const blocking = isOccludingPoint(px, pz, r);
          const targetS = blocking ? 0.001 : 1.0;
          if (Math.abs(it.visScale - targetS) > 0.002) {
            if (blocking && distToCam < r + 3.8) {
              // Instant clear if a canopy/prop is right at the camera lens so it NEVER flashes across the viewport!
              it.visScale = 0.001;
            } else {
              const rate = blocking ? 0.52 : 0.16;
              it.visScale += (targetS - it.visScale) * rate;
              if (Math.abs(it.visScale - targetS) < 0.012) it.visScale = targetS;
            }
            tmpPos.set(it.pos[0], it.pos[1], it.pos[2]);
            const rot = it.rot || [0, 0, 0];
            tmpEuler.set(rot[0], rot[1], rot[2]);
            tmpQuat.setFromEuler(tmpEuler);
            const s = it.scl || [1, 1, 1];
            tmpScale.set(s[0] * it.visScale, s[1] * it.visScale, s[2] * it.visScale);
            tmpMat4.compose(tmpPos, tmpQuat, tmpScale);
            grp.inst.setMatrixAt(i, tmpMat4);
            dirty = true;
          }
        }
        if (dirty) grp.inst.instanceMatrix.needsUpdate = true;
      }

      // Dynamically hide/restore non-instanced tall walls, arches, cave ribs, fireplaces & post flames when blocking!
      for (let m = 0; m < occluderMeshList.length; m++) {
        const om = occluderMeshList[m];
        let blocked = false;
        if (om.pts) {
          for (let k = 0; k < om.pts.length; k++) {
            if (isOccludingPoint(om.pts[k][0], om.pts[k][1], om.radius)) { blocked = true; break; }
          }
        } else {
          blocked = isOccludingPoint(om.x, om.z, om.radius);
        }
        om.mesh.visible = !blocked;
      }
    };
    scene.add(occlHook);

    const tmpMat4 = new THREE.Matrix4();
    const tmpPos = new THREE.Vector3();
    const tmpQuat = new THREE.Quaternion();
    const tmpEuler = new THREE.Euler();
    const tmpScale = new THREE.Vector3();

    function clearGroup(g) {
      while (g.children.length > 0) g.remove(g.children[0]);
    }

    function updateSkyColors(topHex, midHex, horHex) {
      const cTop = new THREE.Color(topHex);
      const cMid = new THREE.Color(midHex);
      const cHor = new THREE.Color(horHex);
      const pos = skyGeo.attributes.position;
      const col = skyGeo.attributes.color;
      const tmp = new THREE.Color();
      for (let i = 0; i < pos.count; i++) {
        const yn = Math.max(0, Math.min(1, (pos.getY(i) + 6) / 68));
        if (yn < 0.26) {
          tmp.copy(cHor).lerp(cMid, yn / 0.26);
        } else {
          tmp.copy(cMid).lerp(cTop, Math.pow((yn - 0.26) / 0.74, 0.75));
        }
        col.setXYZ(i, tmp.r, tmp.g, tmp.b);
      }
      col.needsUpdate = true;
    }

    /* ---- Textured Sculpted Undulating Terrain (Flat Combat Clearing in Center!) ---- */
    function addSculptedTerrain(innerHex, outerHex, texKind, hillAmp = 1.6, flatRadius = 6.2, rough = 0.90) {
      const geo = new THREE.PlaneGeometry(68, 68, 40, 40);
      geo.rotateX(-Math.PI / 2);
      const pos = geo.attributes.position;
      const colors = new Float32Array(pos.count * 3);
      const cIn = new THREE.Color(innerHex);
      const cOut = new THREE.Color(outerHex);
      const tmp = new THREE.Color();

      for (let i = 0; i < pos.count; i++) {
        const x = pos.getX(i);
        const z = pos.getZ(i);
        const r = Math.hypot(x, z);
        let h = 0;
        // Keep the full 360-degree camera orbit ring (r <= 13.8) low so undulating hills never clip the orbiting camera!
        const safeFlat = Math.max(flatRadius, 13.6);
        if (r > safeFlat) {
          const blend = Math.min(1, (r - safeFlat) / 9.5);
          const smooth = blend * blend * (3 - 2 * blend);
          const n = Math.sin(x * 0.24 + z * 0.16) * 0.65 + Math.cos(z * 0.31 - x * 0.19) * 0.55 + Math.sin((x + z) * 0.12) * 0.45;
          h = smooth * (hillAmp * (0.45 + n * 0.55));
        }
        pos.setY(i, h);
        const cBlend = Math.min(1, Math.max(0, (r - flatRadius * 0.65) / 14 + h * 0.12));
        tmp.copy(cIn).lerp(cOut, cBlend);
        colors[i * 3] = tmp.r; colors[i * 3 + 1] = tmp.g; colors[i * 3 + 2] = tmp.b;
      }
      geo.setAttribute('color', new THREE.BufferAttribute(colors, 3));
      geo.computeVertexNormals();

      const tPair = getGroundTextures(texKind);
      const mat = new THREE.MeshStandardMaterial({
        vertexColors: true,
        map: tPair.map,
        bumpMap: tPair.bump,
        bumpScale: tPair.bumpScale,
        roughness: rough,
        metalness: 0.04
      });
      const mesh = new THREE.Mesh(geo, mat);
      mesh.receiveShadow = true;
      envRoot.add(mesh);
      return mesh;
    }

    /* ---- Distant Layered Horizon Silhouette Ring (Backdrop Depth in 1 Draw Call!) ---- */
    function addHorizonRidge(radius, baseH, peakAmp, hex, freq = 9) {
      const segs = 48;
      const geo = new THREE.CylinderGeometry(radius, radius + 3, baseH, segs, 1, true);
      const pos = geo.attributes.position;
      for (let i = 0; i < pos.count; i++) {
        const y = pos.getY(i);
        if (y > 0) {
          const ang = Math.atan2(pos.getZ(i), pos.getX(i));
          const jagged = Math.abs(Math.sin(ang * freq)) * peakAmp + Math.sin(ang * (freq * 2.3) + 1.1) * (peakAmp * 0.35);
          pos.setY(i, y + jagged);
        }
      }
      geo.computeVertexNormals();
      const m = new THREE.MeshStandardMaterial({ color: hex, roughness: 0.96, metalness: 0.0, side: THREE.BackSide, flatShading: true });
      const mesh = new THREE.Mesh(geo, m);
      mesh.position.y = baseH * 0.42 - 1.2;
      envRoot.add(mesh);
      return mesh;
    }

    function addInstanced(geo, mat, transforms, castShadow = true, receiveShadow = true, occludeRadius = 0) {
      if (!transforms.length) return null;
      const inst = new THREE.InstancedMesh(geo, mat, transforms.length);
      const items = [];
      transforms.forEach((t, idx) => {
        tmpPos.set(t.pos[0], t.pos[1], t.pos[2]);
        const r = t.rot || [0, 0, 0];
        tmpEuler.set(r[0], r[1], r[2]);
        tmpQuat.setFromEuler(tmpEuler);
        const s = t.scl || [1, 1, 1];
        tmpScale.set(s[0], s[1], s[2]);
        tmpMat4.compose(tmpPos, tmpQuat, tmpScale);
        inst.setMatrixAt(idx, tmpMat4);
        if (t.color !== undefined) inst.setColorAt(idx, new THREE.Color(t.color));
        if (occludeRadius > 0) items.push({ pos: t.pos, rot: r, scl: s, radius: occludeRadius, visScale: 1.0 });
      });
      inst.instanceMatrix.needsUpdate = true;
      if (inst.instanceColor) inst.instanceColor.needsUpdate = true;
      inst.castShadow = castShadow;
      inst.receiveShadow = receiveShadow;
      envRoot.add(inst);
      if (occludeRadius > 0) occluderInstList.push({ inst, items });
      return inst;
    }

    function addProp(geo, color, pos, rot, scl, opts = {}) {
      const m = new THREE.MeshStandardMaterial({
        color,
        map: opts.map || null,
        bumpMap: opts.bumpMap || null,
        bumpScale: opts.bumpScale || 0,
        roughness: opts.rough !== undefined ? opts.rough : 0.78,
        metalness: opts.metal || 0.06,
        emissive: opts.emissive || 0x000000,
        emissiveIntensity: opts.emissiveIntensity || (opts.emissive ? 0.85 : 0),
        transparent: !!opts.transparent,
        opacity: opts.opacity !== undefined ? opts.opacity : 1,
        flatShading: opts.flat !== undefined ? opts.flat : false,
        side: opts.doubleSided ? THREE.DoubleSide : THREE.FrontSide
      });
      const mesh = new THREE.Mesh(geo, m);
      if (pos) mesh.position.set(pos[0], pos[1], pos[2]);
      if (rot) mesh.rotation.set(rot[0], rot[1], rot[2]);
      if (scl) mesh.scale.set(scl[0], scl[1], scl[2]);
      mesh.castShadow = opts.castShadow !== false;
      mesh.receiveShadow = opts.receiveShadow !== false;
      envRoot.add(mesh);
      return mesh;
    }

    function makeBranchTube(pts, r0, r1, segs = 10) {
      const curve = new THREE.CatmullRomCurve3(pts.map(p => new THREE.Vector3(...p)));
      const frames = curve.computeFrenetFrames(segs, false);
      const radSegs = 6;
      const pos = [], uvs = [], idx = [];
      for (let i = 0; i <= segs; i++) {
        const u = i / segs;
        const P = curve.getPointAt(u);
        const N = frames.normals[i], B = frames.binormals[i];
        const r = r0 + (r1 - r0) * u;
        for (let j = 0; j <= radSegs; j++) {
          const v = (j / radSegs) * Math.PI * 2;
          pos.push(P.x + r * (Math.cos(v) * N.x + Math.sin(v) * B.x), P.y + r * (Math.cos(v) * N.y + Math.sin(v) * B.y), P.z + r * (Math.cos(v) * N.z + Math.sin(v) * B.z));
          uvs.push(u * 2, j / radSegs);
        }
      }
      const st = radSegs + 1;
      for (let i = 0; i < segs; i++) for (let j = 0; j < radSegs; j++) {
        const a = i * st + j, b = (i + 1) * st + j, c = (i + 1) * st + j + 1, d = i * st + j + 1;
        // Outward CCW winding matching Frenet frame (T, N, B)
        idx.push(a, d, b, b, d, c);
      }
      const geo = new THREE.BufferGeometry();
      geo.setAttribute('position', new THREE.Float32BufferAttribute(pos, 3));
      geo.setAttribute('uv', new THREE.Float32BufferAttribute(uvs, 2));
      geo.setIndex(idx);
      geo.computeVertexNormals();
      return geo;
    }

    /* ---- Shared Flame / Brazier / Fireplace Light Spawner ---- */
    const sharedFlameOuterGeo = new THREE.ConeGeometry(0.28, 0.68, 7);
    const sharedFlameCoreGeo = new THREE.ConeGeometry(0.15, 0.44, 6);
    const sharedHaloGeo = new THREE.SphereGeometry(0.85, 10, 7);
    const sharedFlameOuterMat = new THREE.MeshBasicMaterial({ color: 0xff6a18 });
    const sharedFlameCoreMat = new THREE.MeshBasicMaterial({ color: 0xffe868 });
    const sharedHaloMat = new THREE.MeshBasicMaterial({ color: 0xff8822, transparent: true, opacity: 0.14, depthWrite: false });

    function addFlameLight(x, y, z, scale = 1.0, lightIntensity = 2.2, occludeR = 0) {
      const fGrp = new THREE.Group();
      const flOuter = new THREE.Mesh(sharedFlameOuterGeo, sharedFlameOuterMat);
      flOuter.position.set(x, y, z); flOuter.scale.setScalar(scale);
      const flCore = new THREE.Mesh(sharedFlameCoreGeo, sharedFlameCoreMat);
      flCore.position.set(x, y - 0.04 * scale, z); flCore.scale.setScalar(scale);
      const halo = new THREE.Mesh(sharedHaloGeo, sharedHaloMat);
      halo.position.set(x, y + 0.08 * scale, z); halo.scale.setScalar(scale);
      fGrp.add(flOuter, flCore, halo);
      envRoot.add(fGrp);
      if (occludeR > 0) occluderMeshList.push({ mesh: fGrp, x, z, radius: occludeR });

      if (lightIntensity > 0) {
        const pt = new THREE.PointLight(0xff842a, lightIntensity, 18, 1.45);
        pt.position.set(x, y + 0.25, z);
        envRoot.add(pt);
        torchLights.push({ light: pt, base: lightIntensity, phase: Math.random() * 10 });
      }
      torchFlames.push({ mesh: flOuter, core: flCore, halo, baseScale: scale, phase: Math.random() * 10 });
      return fGrp;
    }

    function addLightShaft(x, y, z, color, radius = 2.4, height = 14, rotZ = 0.22) {
      const m = new THREE.MeshBasicMaterial({ color, transparent: true, opacity: 0.055, side: THREE.DoubleSide, depthWrite: false });
      const cone = new THREE.Mesh(new THREE.CylinderGeometry(radius * 0.45, radius, height, 12, 1, true), m);
      cone.position.set(x, y, z);
      cone.rotation.z = rotZ;
      envRoot.add(cone);
      occluderMeshList.push({ mesh: cone, x, z, radius: radius * 0.9 });
      return cone;
    }

    /* ---- Instanced Ambient Motes (ALL motes rendered in ONE SINGLE draw call!) ---- */
    function addAmbientMotes(count, color, minY, maxY, spread) {
      const geo = cachedGeo('mote_oct', () => new THREE.OctahedronGeometry(0.068, 0));
      const mat = new THREE.MeshBasicMaterial({ color, transparent: true, opacity: 0.85 });
      const inst = new THREE.InstancedMesh(geo, mat, count);
      moteData = [];
      for (let i = 0; i < count; i++) {
        const bx = (Math.random() - 0.5) * spread;
        const by = minY + Math.random() * (maxY - minY);
        const bz = (Math.random() - 0.5) * spread - 2;
        moteData.push({ baseX: bx, baseY: by, baseZ: bz, speed: 0.45 + Math.random() * 0.9, phase: Math.random() * Math.PI * 2 });
        tmpPos.set(bx, by, bz); tmpQuat.identity(); tmpScale.setScalar(1);
        tmpMat4.compose(tmpPos, tmpQuat, tmpScale);
        inst.setMatrixAt(i, tmpMat4);
      }
      inst.instanceMatrix.needsUpdate = true;
      envRoot.add(inst);
      moteInstanced = inst;
    }

    /* ---- Build Environment using Shared Geometries, Textures & InstancedMesh ---- */
    function buildEnvironment(envId) {
      if (envId === currentEnvId) return;
      currentEnvId = envId || 'dungeon';
      clearGroup(envRoot);
      torchLights = []; torchFlames = []; moteInstanced = null; moteData = [];
      waterPlane = null; waterTexPair = null; voidRings = []; floatShardsInst = null; floatShardData = [];
      occluderInstList = []; occluderMeshList = [];

      const isIndoor = currentEnvId === 'dungeon' || currentEnvId === 'cave' || currentEnvId === 'tavern';
      celestialOrb.visible = !isIndoor && currentEnvId !== 'void';
      const barkTex = getBarkTexture();

      if (currentEnvId === 'forest') {
        const mossTex = getGroundTextures('forestMoss');
        addSculptedTerrain(0x364d28, 0x1c2c16, 'forestMoss', 2.2, 6.4, 0.94);
        addHorizonRidge(34, 6.5, 4.2, 0x132014, 14);
        // Textured mossy compacted earth combat clearing (blends seamlessly with terrain!)
        addProp(cachedGeo('for_clear', () => new THREE.CylinderGeometry(5.8, 6.6, 0.06, 24)), 0x4c422c, [0, -0.01, -0.4], null, null,
          { map: mossTex.map, bumpMap: mossTex.bump, bumpScale: 0.08, rough: 0.96, castShadow: false });

        // Collect InstancedMesh transforms centered cleanly around stage (0, -0.5) so orbit tracks evenly!
        const trunkX = [], pineX = [], oakX = [], rockX = [], shroomX = [];
        for (let i = 0; i < 22; i++) {
          const ang = (i / 22) * Math.PI * 2;
          const r = 10.2 + (i % 3) * 3.8;
          const x = Math.cos(ang) * r, z = Math.sin(ang) * r - 0.5;
          if (z > 3.5 && Math.abs(x) < 9.5) continue;
          const isPine = i % 2 === 0;
          const h = (isPine ? 7.4 : 5.8) + (i % 3) * 1.3;
          trunkX.push({ pos: [x, h * 0.42, z], rot: [Math.sin(i) * 0.06, i, Math.cos(i) * 0.06], scl: [1, h / 6.0, 1] });
          if (isPine) {
            for (let t = 0; t < 4; t++) {
              const s = 1.0 - t * 0.19;
              pineX.push({ pos: [x, h * 0.34 + t * 1.42, z], rot: [0, i + t * 0.5, 0], scl: [s, 1.0 - t * 0.08, s], color: t % 2 === 0 ? 0x1e4020 : 0x2b5628 });
            }
          } else {
            for (let b = 0; b < 3; b++) {
              const ba = (b / 3) * Math.PI * 2 + i;
              oakX.push({ pos: [x + Math.cos(ba) * 1.4, h * 0.86 + (b % 2) * 0.5, z + Math.sin(ba) * 1.4], scl: [1.25, 0.84, 1.25], color: b % 2 === 0 ? 0x284e22 : 0x38662a });
            }
          }
        }
        [[-5.4, 0.35, -3.8], [5.8, 0.40, -4.4], [-7.2, 0.48, 1.4], [6.6, 0.36, 1.8], [-2.8, 0.30, -8.5], [3.5, 0.38, -8.2]].forEach(([rx, ry, rz], idx) => {
          rockX.push({ pos: [rx, ry, rz], rot: [0.2, idx, 0], scl: [1.3, 0.65, 1.0] });
          shroomX.push({ pos: [rx + 0.55, 0.22, rz + 0.5], scl: [1.2, 0.5, 1.2] });
        });

        addInstanced(cachedGeo('for_trunk', () => new THREE.CylinderGeometry(0.24, 0.58, 6.0, 8)), new THREE.MeshStandardMaterial({ color: 0x4b331f, map: barkTex, roughness: 0.94 }), trunkX, true, true, 2.2);
        addInstanced(cachedGeo('for_pine', () => new THREE.ConeGeometry(2.35, 2.55, 8)), new THREE.MeshStandardMaterial({ color: 0xffffff, roughness: 0.88, flatShading: true }), pineX, true, true, 3.2);
        addInstanced(cachedGeo('for_oak', () => new THREE.DodecahedronGeometry(1.45, 1)), new THREE.MeshStandardMaterial({ color: 0xffffff, roughness: 0.88 }), oakX, true, true, 3.0);
        addInstanced(cachedGeo('for_rock', () => new THREE.DodecahedronGeometry(0.95, 1)), new THREE.MeshStandardMaterial({ color: 0x525b4d, map: getGroundTextures('mountainRock').map, roughness: 0.92 }), rockX, true, true, 1.5);
        addInstanced(cachedGeo('for_shrm', () => new THREE.SphereGeometry(0.20, 7, 5)), new THREE.MeshStandardMaterial({ color: 0x88ffaa, emissive: 0x33aa66, emissiveIntensity: 0.72 }), shroomX, false, false, 1.0);

        addLightShaft(-3.5, 7, -4.5, 0xffe8a8, 2.6, 15, 0.22);
        addLightShaft(4.2, 7, -6.2, 0xffe8a8, 2.2, 15, 0.22);
        addAmbientMotes(36, 0xd8ff6e, 0.5, 4.6, 18);

      } else if (currentEnvId === 'swamp') {
        addSculptedTerrain(0x2d3826, 0x182218, 'swampMud', 1.8, 5.5, 0.94);
        addHorizonRidge(34, 5.2, 3.2, 0x14201a, 12);
        // Animated UV-scrolling murky reflective swamp water!
        waterTexPair = getGroundTextures('waterWave');
        waterPlane = addProp(cachedGeo('sw_water', () => new THREE.CircleGeometry(30, 32)), 0x1a3c32, [0, 0.05, 0], [-Math.PI / 2, 0, 0], null,
          { map: waterTexPair.map, bumpMap: waterTexPair.bump, bumpScale: 0.14, rough: 0.10, metal: 0.44, transparent: true, opacity: 0.82, castShadow: false });
        // Dry mossy bog combat islet
        const mudTex = getGroundTextures('swampMud');
        addProp(cachedGeo('sw_isle', () => new THREE.CylinderGeometry(5.6, 6.8, 0.24, 22)), 0x3c442e, [0, -0.01, -0.5], null, null,
          { map: mudTex.map, bumpMap: mudTex.bump, bumpScale: 0.08, rough: 0.94, castShadow: false });

        const trunkX = [], mossX = [], padX = [], bloomX = [], reedX = [];
        for (let i = 0; i < 16; i++) {
          const ang = (i / 16) * Math.PI * 2;
          const r = 9.8 + (i % 3) * 3.4;
          const x = Math.cos(ang) * r, z = Math.sin(ang) * r - 0.5;
          if (z > 3.5 && Math.abs(x) < 9.5) continue;
          const h = 6.2 + (i % 3) * 1.4;
          trunkX.push({ pos: [x, h * 0.42, z], rot: [Math.sin(i * 2) * 0.14, i, Math.cos(i) * 0.12], scl: [1, h / 6.0, 1] });
          for (let b = 0; b < 3; b++) {
            const ba = (b / 3) * Math.PI * 2 + i;
            mossX.push({ pos: [x + Math.cos(ba) * 1.6, h * 0.72, z + Math.sin(ba) * 1.6], rot: [Math.PI, 0, 0], scl: [1, 1.1, 1] });
          }
        }
        for (let i = 0; i < 20; i++) {
          const ang = (i / 20) * Math.PI * 2;
          const r = 6.3 + (i % 3) * 1.9;
          const lx = Math.cos(ang) * r, lz = Math.sin(ang) * r;
          padX.push({ pos: [lx, 0.07, lz], rot: [0, i, 0] });
          if (i % 3 === 0) bloomX.push({ pos: [lx, 0.16, lz], scl: [1, 0.7, 1] });
          if (i % 2 === 0) reedX.push({ pos: [lx * 0.94, 0.65, lz * 0.94], rot: [0.08, i, -0.06] });
        }
        addInstanced(cachedGeo('sw_tr', () => new THREE.CylinderGeometry(0.18, 0.64, 6.2, 7)), new THREE.MeshStandardMaterial({ color: 0x3c342a, map: barkTex, roughness: 0.94 }), trunkX, true, true, 2.2);
        addInstanced(cachedGeo('sw_ms', () => new THREE.ConeGeometry(0.32, 2.0, 6)), new THREE.MeshStandardMaterial({ color: 0x4e6648, roughness: 0.95, transparent: true, opacity: 0.78 }), mossX, false, false, 2.4);
        addInstanced(cachedGeo('sw_pd', () => new THREE.CylinderGeometry(0.44, 0.44, 0.03, 10, 1, false, 0, Math.PI * 1.82)), new THREE.MeshStandardMaterial({ color: 0x2d6232, roughness: 0.72 }), padX, false, true);
        addInstanced(cachedGeo('sw_bl', () => new THREE.OctahedronGeometry(0.15, 0)), new THREE.MeshStandardMaterial({ color: 0xf2cce0, emissive: 0x773366, emissiveIntensity: 0.35 }), bloomX, false, false);
        addInstanced(cachedGeo('sw_rd', () => new THREE.CylinderGeometry(0.03, 0.05, 1.4, 5)), new THREE.MeshStandardMaterial({ color: 0x4c5e34, roughness: 0.9 }), reedX, false, true, 1.0);
        addAmbientMotes(32, 0x66ffcc, 0.35, 3.6, 18);

      } else if (currentEnvId === 'dungeon') {
        const dTex = getGroundTextures('dungeonStone');
        addSculptedTerrain(0x32303a, 0x1e1c26, 'dungeonStone', 0.25, 18, 0.86);
        // Sculpted octagonal stone combat dais + gilded rune ring
        addProp(cachedGeo('dn_dais', () => new THREE.CylinderGeometry(6.6, 7.1, 0.22, 8)), 0x42404c, [0, -0.09, -0.4], [0, Math.PI / 8, 0], null,
          { map: dTex.map, bumpMap: dTex.bump, bumpScale: 0.12, rough: 0.84, castShadow: false });
        addProp(cachedGeo('dn_ring', () => new THREE.TorusGeometry(5.8, 0.075, 6, 28)), 0x9c7b40, [0, 0.03, -0.4], [Math.PI / 2, 0, 0], null, { metal: 0.72, rough: 0.32, castShadow: false });

        // Rear vaulted crypt wall backdrop (multi-point occlusion clearing so back-orbit is 100% clear!)
        const dnWall = addProp(cachedGeo('dn_wall', () => new THREE.BoxGeometry(28, 12, 1.2)), 0x2a2832, [0, 5.5, -13.2], null, null,
          { map: dTex.map, bumpMap: dTex.bump, bumpScale: 0.14, rough: 0.92, castShadow: false });
        occluderMeshList.push({ mesh: dnWall, pts: [[-10, -13.2], [-4, -13.2], [0, -13.2], [4, -13.2], [10, -13.2]], radius: 2.8 });

        // Instanced flagstones, fluted columns, plinths/capitals, portcullis bars, brazier bowls!
        const flagX = [], colX = [], capX = [], barX = [], brazBowlX = [], brazPedX = [];
        for (let i = 0; i < 18; i++) {
          const ang = (i / 18) * Math.PI * 2;
          flagX.push({ pos: [Math.cos(ang) * 7.8, 0.015, Math.sin(ang) * 7.8 - 0.4], rot: [0, ang, 0] });
        }
        const pilCoords = [[-6.8, -2.2], [6.8, -2.2], [-7.6, -7.8], [7.6, -7.8], [-4.5, -11.2], [4.5, -11.2]];
        pilCoords.forEach(([px, pz], idx) => {
          colX.push({ pos: [px, 3.8, pz] });
          capX.push({ pos: [px, 0.28, pz] }, { pos: [px, 7.55, pz] });
          if (idx < 4) {
            const bx = px + (px < 0 ? 1.15 : -1.15), bz = pz + 0.65;
            brazBowlX.push({ pos: [bx, 1.30, bz] });
            brazPedX.push({ pos: [bx, 0.60, bz] });
            addFlameLight(bx, 1.72, bz, 1.05, 2.3, 1.4);
          }
        });
        for (let b = -3; b <= 3; b++) barX.push({ pos: [b * 1.05, 3.7, -11.2] });

        const stoneMat = new THREE.MeshStandardMaterial({ color: 0x4c4a56, map: dTex.map, bumpMap: dTex.bump, bumpScale: 0.12, roughness: 0.86 });
        const ironMat = new THREE.MeshStandardMaterial({ color: 0x242630, metalness: 0.86, roughness: 0.30 });
        addInstanced(cachedGeo('dn_flag', () => new THREE.BoxGeometry(1.4, 0.08, 1.1)), stoneMat, flagX, false, true);
        addInstanced(cachedGeo('dn_col', () => new THREE.CylinderGeometry(0.56, 0.64, 7.6, 10)), stoneMat, colX, true, true, 2.0);
        addInstanced(cachedGeo('dn_cap', () => new THREE.BoxGeometry(1.65, 0.55, 1.65)), stoneMat, capX, true, true, 2.0);
        addInstanced(cachedGeo('dn_bar', () => new THREE.CylinderGeometry(0.06, 0.06, 7.4, 6)), ironMat, barX, true, true, 1.8);
        addInstanced(cachedGeo('dn_bb', () => new THREE.CylinderGeometry(0.42, 0.24, 0.45, 9)), ironMat, brazBowlX, true, true, 1.4);
        addInstanced(cachedGeo('dn_bp', () => new THREE.CylinderGeometry(0.14, 0.22, 1.15, 7)), stoneMat, brazPedX, true, true, 1.4);

        // Sweeping gothic stone arch & portcullis crossbar (registered for orbit occlusion clearing!)
        const archPts = [[-4.5, 0, -11.2], [-4.5, 5.2, -11.2], [-2.2, 7.8, -11.2], [0, 8.6, -11.2], [2.2, 7.8, -11.2], [4.5, 5.2, -11.2], [4.5, 0, -11.2]];
        const dnArch = addProp(cachedGeo('dn_arch', () => makeBranchTube(archPts, 0.46, 0.46, 16)), 0x42404c, [0, 0, 0], null, null, { map: dTex.map, rough: 0.88 });
        const dnXbar = addProp(cachedGeo('dn_xbar', () => new THREE.BoxGeometry(8.8, 0.22, 0.22)), 0x242630, [0, 4.6, -11.2], null, null, { metal: 0.86 });
        occluderMeshList.push({ mesh: dnArch, pts: [[-4.2, -11.2], [0, -11.2], [4.2, -11.2]], radius: 2.2 });
        occluderMeshList.push({ mesh: dnXbar, pts: [[-3.5, -11.2], [0, -11.2], [3.5, -11.2]], radius: 2.0 });
        addAmbientMotes(26, 0xffaa44, 0.6, 5.0, 16);

      } else if (currentEnvId === 'cave') {
        addSculptedTerrain(0x302b3a, 0x1e1a28, 'mountainRock', 3.2, 6.2, 0.94);
        addHorizonRidge(32, 9.0, 5.0, 0x181422, 10);
        // Animated luminous Underdark subterranean mineral pool!
        waterTexPair = getGroundTextures('waterWave');
        waterPlane = addProp(cachedGeo('cv_pool', () => new THREE.CircleGeometry(4.6, 24)), 0x1a546c, [-4.4, 0.04, -5.0], [-Math.PI / 2, 0, 0], null,
          { map: waterTexPair.map, bumpMap: waterTexPair.bump, bumpScale: 0.14, rough: 0.08, metal: 0.45, emissive: 0x0c3448, emissiveIntensity: 0.55, transparent: true, opacity: 0.85, castShadow: false });

        const stagX = [], crysCyanX = [], crysPurpX = [];
        for (let i = 0; i < 18; i++) {
          const ang = (i / 18) * Math.PI * 2;
          const r = 9.6 + (i % 3) * 3.4;
          const x = Math.cos(ang) * r, z = Math.sin(ang) * r - 0.5;
          if (z > 3.5 && Math.abs(x) < 9.5) continue;
          const sh = 4.2 + (i % 3) * 2.4;
          stagX.push({ pos: [x, sh * 0.44, z], rot: [0, i, 0], scl: [1.1, sh / 5.0, 0.95] });
          if (i % 2 === 0) {
            const target = i % 4 === 0 ? crysCyanX : crysPurpX;
            for (let c = 0; c < 3; c++) {
              target.push({
                pos: [x * 0.80 + (c - 1) * 0.45, 0.65 + c * 0.25, z * 0.80 + (c - 1) * 0.3],
                rot: [0.2 * c, i + c, (c - 1) * 0.35],
                scl: [0.55, 2.2 - c * 0.3, 0.55]
              });
            }
            if (i % 4 === 0) {
              const pt = new THREE.PointLight(0x4ce0ff, 1.5, 14);
              pt.position.set(x * 0.80, 1.6, z * 0.80);
              envRoot.add(pt);
            }
          }
        }
        const rockTex = getGroundTextures('mountainRock');
        addInstanced(cachedGeo('cv_stag', () => new THREE.ConeGeometry(1.35, 5.0, 7)), new THREE.MeshStandardMaterial({ color: 0x3b3648, map: rockTex.map, flatShading: true, roughness: 0.92 }), stagX, true, true, 2.6);
        addInstanced(cachedGeo('cv_crys', () => new THREE.OctahedronGeometry(0.42, 0)), new THREE.MeshStandardMaterial({ color: 0x4ce0ff, emissive: 0x22b8ee, emissiveIntensity: 1.05, roughness: 0.14, flatShading: true }), crysCyanX, true, true, 1.8);
        addInstanced(cachedGeo('cv_crys', () => new THREE.OctahedronGeometry(0.42, 0)), new THREE.MeshStandardMaterial({ color: 0xbb55ff, emissive: 0x8822dd, emissiveIntensity: 1.05, roughness: 0.14, flatShading: true }), crysPurpX, true, true, 1.8);

        const rib = cachedGeo('cv_rib', () => makeBranchTube([[-10, 0, -8], [-8, 7.5, -8], [0, 10.5, -8], [8, 7.5, -8], [10, 0, -8]], 0.95, 0.95, 14));
        const cvRib = addProp(rib, 0x322d3e, [0, 0, 0], null, null, { map: rockTex.map, flat: true, rough: 0.95 });
        occluderMeshList.push({ mesh: cvRib, pts: [[-9, -8], [-4, -8], [0, -8], [4, -8], [9, -8]], radius: 2.4 });
        addAmbientMotes(34, 0x88eeff, 0.5, 5.2, 18);

      } else if (currentEnvId === 'tavern') {
        const plankTex = getGroundTextures('tavernPlanks');
        const stoneTex = getGroundTextures('dungeonStone');
        const rugTex = getGroundTextures('tavernRug');
        // Rich dark-oak planked tavern floor + woven medieval tapestry rug (NO flat pink!)
        addProp(cachedGeo('tv_flr', () => new THREE.BoxGeometry(34, 0.2, 34)), 0x623d22, [0, -0.1, 0], null, null,
          { map: plankTex.map, bumpMap: plankTex.bump, bumpScale: 0.12, rough: 0.80, castShadow: false });
        addProp(cachedGeo('tv_rug_tex', () => new THREE.BoxGeometry(8.8, 0.035, 5.4)), 0xffffff, [0, 0.018, -0.5], null, null,
          { map: rugTex.map, bumpMap: rugTex.bump, bumpScale: 0.04, rough: 0.94, castShadow: false });

        // Rear timber tavern wall & grand stone hearth fireplace (registered for dynamic orbit occlusion clearing!)
        const tvWallPts = [[-12, -13.8], [-6, -13.8], [0, -13.8], [6, -13.8], [12, -13.8]];
        const tvWall = addProp(cachedGeo('tv_wall2', () => new THREE.PlaneGeometry(34, 12.0)), 0x483224, [0, 5.8, -14.8], null, null, { map: plankTex.map, rough: 0.88, castShadow: false });
        occluderMeshList.push({ mesh: tvWall, pts: tvWallPts, radius: 3.0 });
        // GRAND SCULPTED STONE HEARTH FIREPLACE (all hearth meshes hide together when orbiting behind the rear wall!)
        const hearthMeshes = [
          addProp(cachedGeo('tv_chim', () => new THREE.BoxGeometry(6.2, 10.6, 1.6)), 0x625c58, [0, 5.3, -13.9], null, null, { map: stoneTex.map, bumpMap: stoneTex.bump, bumpScale: 0.14, rough: 0.92 }),
          addProp(cachedGeo('tv_hrth', () => new THREE.BoxGeometry(6.8, 0.36, 2.4)), 0x524c48, [0, 0.18, -13.55], null, null, { map: stoneTex.map, rough: 0.90 }),
          addProp(cachedGeo('tv_mntl', () => new THREE.BoxGeometry(6.8, 0.40, 2.1)), 0x422614, [0, 3.85, -13.65], null, null, { map: plankTex.map, rough: 0.76 }),
          addProp(cachedGeo('tv_fbox', () => new THREE.BoxGeometry(3.6, 2.6, 0.9)), 0x100806, [0, 1.60, -13.15], null, null, { rough: 0.96, castShadow: false }),
          addProp(cachedGeo('tv_embr', () => new THREE.BoxGeometry(3.0, 0.26, 0.85)), 0xff4408, [0, 0.46, -13.05], null, null, { emissive: 0xff3300, emissiveIntensity: 1.5, castShadow: false }),
          addProp(cachedGeo('tv_log', () => new THREE.CylinderGeometry(0.17, 0.19, 2.3, 8)), 0x281810, [0, 0.64, -12.98], [0, 0.22, Math.PI / 2], null, { map: barkTex, rough: 0.94 }),
          addProp(cachedGeo('tv_log', () => new THREE.CylinderGeometry(0.17, 0.19, 2.3, 8)), 0x24140c, [0.1, 0.82, -13.04], [0, -0.30, Math.PI / 2], null, { map: barkTex, rough: 0.94 }),
          addProp(cachedGeo('tv_caul', () => new THREE.SphereGeometry(0.50, 10, 8)), 0x1c1e24, [-1.05, 1.12, -12.92], null, [1, 0.86, 1], { metal: 0.86, rough: 0.35 }),
          addFlameLight(-0.72, 1.25, -12.95, 1.35, 0),
          addFlameLight(0.0, 1.48, -12.92, 1.80, 3.6),
          addFlameLight(0.75, 1.22, -12.95, 1.30, 0)
        ];
        hearthMeshes.forEach(hm => occluderMeshList.push({ mesh: hm, pts: [[-3.4, -13.4], [0, -13.4], [3.4, -13.4]], radius: 2.8 }));

        // Hanging wrought-iron wagon-wheel chandelier raised cleanly above sightline (y = 7.4)
        addProp(cachedGeo('tv_chnd', () => new THREE.TorusGeometry(2.1, 0.08, 7, 22)), 0x242228, [0, 7.4, -1.8], [Math.PI / 2, 0, 0], null, { metal: 0.88, rough: 0.3 });

        // Instanced oak posts, rafters, barrels, barrel hoops, tables, candles, tankards!
        const postX = [], barrelX = [], hoopX = [], candleX = [], tableX = [], mugX = [];
        [[-7.8, -5.8], [7.8, -5.8], [-7.8, 1.6], [7.8, 1.6]].forEach(([px, pz]) => {
          postX.push({ pos: [px, 4.8, pz] });
          addFlameLight(px + (px < 0 ? 0.55 : -0.55), 3.8, pz, 0.72, 1.7, 1.8);
        });
        for (let c = 0; c < 6; c++) {
          const ang = (c / 6) * Math.PI * 2;
          const cx = Math.cos(ang) * 2.1, cz = -1.8 + Math.sin(ang) * 2.1;
          candleX.push({ pos: [cx, 7.6, cz] });
          if (c % 2 === 0) addFlameLight(cx, 7.92, cz, 0.45, 1.2);
        }
        [[-6.0, -6.8], [-4.9, -7.5], [6.0, -6.8], [6.6, -5.5]].forEach(([bx, bz]) => {
          barrelX.push({ pos: [bx, 0.54, bz] });
          hoopX.push({ pos: [bx, 0.84, bz], rot: [Math.PI / 2, 0, 0] }, { pos: [bx, 0.26, bz], rot: [Math.PI / 2, 0, 0] });
        });
        [[-5.8, -1.8], [5.8, -1.8]].forEach(([tx, tz]) => {
          tableX.push({ pos: [tx, 0.96, tz] });
          mugX.push({ pos: [tx + 0.35, 1.14, tz + 0.2] });
        });

        const oakMat = new THREE.MeshStandardMaterial({ color: 0x5c381e, map: plankTex.map, roughness: 0.82 });
        const ironMat = new THREE.MeshStandardMaterial({ color: 0x24262c, metalness: 0.85, roughness: 0.32 });
        addInstanced(cachedGeo('tv_post', () => new THREE.BoxGeometry(0.60, 9.6, 0.60)), oakMat, postX, true, true, 2.0);
        addInstanced(cachedGeo('tv_barl', () => new THREE.CylinderGeometry(0.46, 0.42, 1.08, 10)), oakMat, barrelX, true, true, 1.4);
        addInstanced(cachedGeo('tv_hoop', () => new THREE.TorusGeometry(0.46, 0.03, 5, 14)), ironMat, hoopX, true, true, 1.4);
        addInstanced(cachedGeo('tv_cndl', () => new THREE.CylinderGeometry(0.06, 0.07, 0.32, 6)), new THREE.MeshStandardMaterial({ color: 0xf4ead2, roughness: 0.7 }), candleX);
        addInstanced(cachedGeo('tv_tbl', () => new THREE.CylinderGeometry(1.15, 1.15, 0.14, 14)), oakMat, tableX, true, true, 1.4);
        addInstanced(cachedGeo('tv_mug', () => new THREE.CylinderGeometry(0.08, 0.10, 0.22, 7)), new THREE.MeshStandardMaterial({ color: 0xd8a83c, metalness: 0.86, roughness: 0.24 }), mugX, true, true, 1.2);
        addAmbientMotes(26, 0xffaa44, 0.6, 4.6, 14);

      } else if (currentEnvId === 'mountain') {
        const rockTex = getGroundTextures('mountainRock');
        addSculptedTerrain(0x545862, 0x8692a2, 'mountainRock', 3.8, 6.2, 0.92);
        addHorizonRidge(38, 12.0, 9.5, 0x2e3646, 11);

        const peakX = [], snowX = [], cairnX = [], pineTrX = [], pineTopX = [];
        const coords = [[-10.5, -3.5, 1.2], [10.5, -3.5, 1.1], [-12.5, -10.5, 1.5], [12.5, -10.5, 1.4], [-6.5, -15.5, 1.8], [6.5, -15.5, 1.7], [0, -19, 2.1]];
        coords.forEach(([x, z, h], i) => {
          peakX.push({ pos: [x, 5.2 * h, z], rot: [0, i * 0.9, 0], scl: [1.15, h, 1.0] });
          snowX.push({ pos: [x, 9.2 * h, z], rot: [0, i * 0.9, 0], scl: [1.15, h, 1.0] });
        });
        [[-6.8, -5.2], [7.2, -5.8], [-8.4, -1.2], [8.0, -0.8]].forEach(([px, pz], idx) => {
          pineTrX.push({ pos: [px, 2.8, pz], scl: [0.85, 1.0, 0.85] });
          for (let t = 0; t < 3; t++) {
            const s = 0.88 - t * 0.22;
            pineTopX.push({ pos: [px, 2.4 + t * 1.4, pz], rot: [0, idx + t, 0], scl: [s, 0.95, s] });
          }
        });
        [0, 0.42, 0.78, 1.08].forEach((cy, idx) => {
          const s = 1.0 - idx * 0.2;
          cairnX.push({ pos: [-5.6, cy + 0.22, -1.8], rot: [0, idx, 0], scl: [1.2 * s, 0.6 * s, 1.1 * s] });
        });
        addInstanced(cachedGeo('mt_pk', () => new THREE.ConeGeometry(4.2, 12, 7)), new THREE.MeshStandardMaterial({ color: 0x484e5c, map: rockTex.map, flatShading: true, roughness: 0.94 }), peakX, true, true, 4.4);
        addInstanced(cachedGeo('mt_sn', () => new THREE.ConeGeometry(1.75, 4.4, 7)), new THREE.MeshStandardMaterial({ color: 0xeaf2fa, flatShading: true, roughness: 0.72 }), snowX, true, true, 3.6);
        addInstanced(cachedGeo('mt_tr', () => new THREE.CylinderGeometry(0.22, 0.46, 5.6, 7)), new THREE.MeshStandardMaterial({ color: 0x3b2718, map: barkTex, roughness: 0.94 }), pineTrX, true, true, 2.2);
        addInstanced(cachedGeo('mt_pn', () => new THREE.ConeGeometry(2.0, 2.3, 8)), new THREE.MeshStandardMaterial({ color: 0x203e28, flatShading: true, roughness: 0.88 }), pineTopX, true, true, 3.0);
        addInstanced(cachedGeo('mt_cr', () => new THREE.DodecahedronGeometry(0.48, 0)), new THREE.MeshStandardMaterial({ color: 0x6a6e76, flatShading: true, roughness: 0.9 }), cairnX, true, true, 1.2);
        addAmbientMotes(28, 0xe0f0ff, 0.8, 6.0, 20);

      } else if (currentEnvId === 'desert') {
        const stoneTex = getGroundTextures('dungeonStone');
        addSculptedTerrain(0xd4a862, 0xaa783a, 'desertSand', 2.8, 6.2, 0.92);
        addHorizonRidge(38, 6.2, 4.6, 0x8a6034, 7);

        const obX = [], capX = [];
        [[-7.2, -5.8], [7.6, -6.8], [-11.5, -11.2], [11.2, -12.0]].forEach(([ox, oz], i) => {
          const rot = [i % 2 ? 0.16 : 0.04, Math.PI / 4, i % 2 ? -0.18 : 0.06];
          obX.push({ pos: [ox, 3.2, oz], rot });
          capX.push({ pos: [ox + (i % 2 ? 0.62 : -0.18), 6.8, oz + (i % 2 ? 0.50 : 0.1)], rot });
        });
        addInstanced(cachedGeo('ds_ob', () => new THREE.CylinderGeometry(0.46, 0.78, 6.8, 4)), new THREE.MeshStandardMaterial({ color: 0xb2905c, map: stoneTex.map, flatShading: true, roughness: 0.88 }), obX, true, true, 2.2);
        addInstanced(cachedGeo('ds_cp', () => new THREE.ConeGeometry(0.46, 0.85, 4)), new THREE.MeshStandardMaterial({ color: 0xdca83e, metalness: 0.80, roughness: 0.28 }), capX, true, true, 2.2);

        // Instanced colossal leviathan ribcage protruding from desert sand!
        const ribGeo = cachedGeo('ds_rib', () => makeBranchTube([[0, -0.1, 0], [1.0, 1.9, -0.3], [-0.8, 3.1, -0.7]], 0.18, 0.06, 9));
        const ribX = [];
        for (let r = 0; r < 5; r++) ribX.push({ pos: [5.4 + r * 0.55, 0, -1.8 - r * 0.95] });
        addInstanced(ribGeo, new THREE.MeshStandardMaterial({ color: 0xeee4ce, roughness: 0.65 }), ribX, true, true, 2.0);

        addLightShaft(0, 8, -5, 0xffe49c, 4.2, 16, -0.15);
        addAmbientMotes(26, 0xf8dc88, 0.4, 4.2, 18);

      } else {
        // 'void' — Floating Obsidian Astral Dais + Orbiting Monolith Shards + Arcane Rings
        const dTex = getGroundTextures('dungeonStone');
        addProp(cachedGeo('vd_dais', () => new THREE.CylinderGeometry(7.2, 7.6, 0.26, 28)), 0x161324, [0, -0.13, 0], null, null,
          { map: dTex.map, bumpMap: dTex.bump, bumpScale: 0.06, rough: 0.18, metal: 0.72, castShadow: false });
        const r1 = new THREE.Mesh(cachedGeo('vd_r1', () => new THREE.TorusGeometry(6.8, 0.06, 7, 44)), new THREE.MeshBasicMaterial({ color: 0xe6b84c, transparent: true, opacity: 0.82 }));
        r1.rotation.x = Math.PI / 2; r1.position.y = 0.05;
        const r2 = new THREE.Mesh(cachedGeo('vd_r2', () => new THREE.TorusGeometry(14.2, 0.045, 7, 44)), new THREE.MeshBasicMaterial({ color: 0x7c58ee, transparent: true, opacity: 0.48 }));
        r2.rotation.set(Math.PI / 2 + 0.14, 0, 0.12); r2.position.y = 2.8;
        const r3 = new THREE.Mesh(cachedGeo('vd_r3', () => new THREE.TorusGeometry(16.8, 0.035, 7, 44)), new THREE.MeshBasicMaterial({ color: 0x44ccff, transparent: true, opacity: 0.30 }));
        r3.rotation.set(Math.PI / 2 - 0.14, 0.3, -0.1); r3.position.y = 4.6;
        envRoot.add(r1, r2, r3);
        voidRings.push(r1, r2, r3);

        // Instanced floating fractured obsidian monoliths (1 draw call, orbit-occlusion aware!)
        floatShardData = [];
        const shardTransforms = [];
        for (let i = 0; i < 10; i++) {
          const ang = (i / 10) * Math.PI * 2;
          const r = 13.8 + (i % 2) * 2.6;
          const sx = Math.cos(ang) * r, sz = Math.sin(ang) * r - 0.5;
          if (sz > 3.5 && Math.abs(sx) < 9.5) continue;
          const by = 2.6 + (i % 3) * 1.8;
          const sc = 0.85 + (i % 3) * 0.32;
          floatShardData.push({ x: sx, baseY: by, z: sz, rx: 0.2 * i, ry: i, rz: 0.15, sc, phase: i * 1.1 });
          shardTransforms.push({ pos: [sx, by, sz], rot: [0.2 * i, i, 0.15], scl: [0.55 * sc, 2.2 * sc, 0.55 * sc] });
        }
        floatShardsInst = addInstanced(
          cachedGeo('vd_shrd', () => new THREE.OctahedronGeometry(1.0, 0)),
          new THREE.MeshStandardMaterial({ color: 0x1e1a32, metalness: 0.68, roughness: 0.24, emissive: 0x442288, emissiveIntensity: 0.48, flatShading: true }),
          shardTransforms, true, true, 2.2
        );
        addAmbientMotes(48, 0xbb99ff, 0.4, 8.2, 24);
      }

      applyLighting(currentLighting);
    }

    function applyLighting(mood) {
      currentLighting = mood || 'torchlit';
      const p = LIGHTING_MOODS[currentLighting] || LIGHTING_MOODS.torchlit;
      const isVoid = currentEnvId === 'void';
      const isIndoor = currentEnvId === 'dungeon' || currentEnvId === 'cave' || currentEnvId === 'tavern';

      updateSkyColors(
        isVoid ? 0x050310 : (isIndoor ? 0x0a080e : p.skyTop),
        isVoid ? 0x140a2c : (isIndoor ? 0x18131a : p.skyMid),
        isVoid ? 0x2b1654 : (isIndoor ? 0x2c1d18 : p.skyHor)
      );
      starMat.opacity = isVoid ? 0.95 : (isIndoor ? 0.0 : p.stars);
      celestialMat.color.setHex(p.celestialCol);

      const bgHex = isVoid ? 0x050310 : p.fog;
      const fogHex = isVoid ? 0x0c071c : p.fog;
      scene.background.setHex(bgHex);
      scene.fog.color.setHex(fogHex);
      scene.fog.density = currentWeather === 'fog' ? 0.064 : (isVoid ? 0.012 : 0.020);

      hemiLight.color.setHex(p.hemiSky);
      hemiLight.groundColor.setHex(p.hemiGnd);
      hemiLight.intensity = p.hemiInt;
      keyLight.color.setHex(p.keyCol);
      keyLight.intensity = p.keyInt;
      rimLight.color.setHex(p.rimCol);
      rimLight.intensity = p.rimInt;
      torchLights.forEach(t => { t.base = 2.0 * p.torchMul; });
    }

    function setWeather(weather) {
      currentWeather = weather || 'none';
      clearGroup(weatherRoot);
      weatherParticles = null;
      fogBillows = [];
      weatherKind = currentWeather;
      scene.fog.density = currentWeather === 'fog' ? 0.064 : (currentEnvId === 'void' ? 0.012 : 0.020);
      if (currentWeather === 'none') return;

      if (currentWeather === 'fog') {
        const fMat = new THREE.MeshBasicMaterial({ color: 0xc8d4e0, transparent: true, opacity: 0.08, depthWrite: false });
        const fGeo = cachedGeo('w_fog', () => new THREE.SphereGeometry(3.2, 9, 6));
        for (let i = 0; i < 14; i++) {
          const b = new THREE.Mesh(fGeo, fMat);
          b.position.set((Math.random() - 0.5) * 22, 0.8 + Math.random() * 2.2, (Math.random() - 0.5) * 16 - 2);
          b.scale.set(1.8, 0.45, 1.4);
          b.userData = { speed: 0.45 + Math.random() * 0.55 };
          weatherRoot.add(b);
          fogBillows.push(b);
        }
        return;
      }

      const count = currentWeather === 'rain' ? 480 : (currentWeather === 'snow' ? 320 : 200);
      const positions = new Float32Array(count * 3);
      for (let i = 0; i < count; i++) {
        positions[i * 3] = (Math.random() - 0.5) * 28;
        positions[i * 3 + 1] = Math.random() * 15;
        positions[i * 3 + 2] = (Math.random() - 0.5) * 24;
      }
      const geo = new THREE.BufferGeometry();
      geo.setAttribute('position', new THREE.BufferAttribute(positions, 3));
      const color = currentWeather === 'rain' ? 0x9ec4e8 : (currentWeather === 'snow' ? 0xf0f6ff : 0xff6e22);
      const size = currentWeather === 'rain' ? 0.16 : (currentWeather === 'snow' ? 0.24 : 0.26);
      const m = new THREE.PointsMaterial({ color, size, transparent: true, opacity: 0.85, depthWrite: false });
      weatherParticles = new THREE.Points(geo, m);
      weatherRoot.add(weatherParticles);
    }

    function setTurnSpotlight(active, x = 0, z = 0) {
      spotTargetIntensity = active ? 2.4 : 0;
      turnSpot.target.position.set(x, 0.5, z);
    }

    function update(dt, elapsed) {
      const safeDt = Math.min(dt, 0.05);

      torchLights.forEach(t => {
        t.light.intensity = t.base * (0.86 + Math.sin(elapsed * 9.5 + t.phase) * 0.10 + Math.sin(elapsed * 21.0 + t.phase * 2.1) * 0.06);
      });
      torchFlames.forEach(f => {
        const s = (f.baseScale || 1) * (0.86 + Math.sin(elapsed * 13.5 + f.phase) * 0.18);
        f.mesh.scale.set(s, s * (1.06 + Math.cos(elapsed * 17 + f.phase) * 0.16), s);
        f.mesh.rotation.y += safeDt * 2.2;
        if (f.core) f.core.scale.set(s * 0.95, s * 1.12, s * 0.95);
        if (f.halo) f.halo.scale.setScalar((f.baseScale || 1) * (0.94 + Math.sin(elapsed * 8 + f.phase) * 0.10));
      });

      // Instanced ambient motes update (single draw call!)
      if (moteInstanced && moteData.length) {
        for (let i = 0; i < moteData.length; i++) {
          const d = moteData[i];
          tmpPos.set(
            d.baseX + Math.sin(elapsed * d.speed + d.phase) * 0.72,
            d.baseY + Math.cos(elapsed * d.speed * 1.3 + d.phase) * 0.44,
            d.baseZ + Math.cos(elapsed * d.speed * 0.8 + d.phase) * 0.65
          );
          tmpEuler.set(0, elapsed + d.phase, 0);
          tmpQuat.setFromEuler(tmpEuler);
          tmpScale.setScalar(1);
          tmpMat4.compose(tmpPos, tmpQuat, tmpScale);
          moteInstanced.setMatrixAt(i, tmpMat4);
        }
        moteInstanced.instanceMatrix.needsUpdate = true;
      }

      // Animated rippling water in Swamp & Cave (UV scroll + gentle swell!)
      if (waterPlane && waterTexPair) {
        waterPlane.position.y = 0.045 + Math.sin(elapsed * 1.4) * 0.015;
        waterTexPair.map.offset.x = (elapsed * 0.032) % 1;
        waterTexPair.map.offset.y = (elapsed * 0.022) % 1;
        waterTexPair.bump.offset.x = (-elapsed * 0.026) % 1;
        waterTexPair.bump.offset.y = (elapsed * 0.034) % 1;
      }

      if (voidRings.length) {
        voidRings[0].rotation.z = elapsed * 0.14;
        if (voidRings[1]) voidRings[1].rotation.z = -elapsed * 0.10;
        if (voidRings[2]) voidRings[2].rotation.z = elapsed * 0.07;
      }
      if (floatShardsInst && floatShardData.length) {
        const occGrp = occluderInstList.find(g => g.inst === floatShardsInst);
        for (let i = 0; i < floatShardData.length; i++) {
          const d = floatShardData[i];
          const vs = (occGrp && occGrp.items[i]) ? occGrp.items[i].visScale : 1.0;
          const by = d.baseY + Math.sin(elapsed * 0.8 + d.phase) * 0.42;
          if (occGrp && occGrp.items[i]) occGrp.items[i].pos[1] = by;
          tmpPos.set(d.x, by, d.z);
          tmpEuler.set(d.rx, d.ry + elapsed * 0.25, d.rz);
          tmpQuat.setFromEuler(tmpEuler);
          tmpScale.set(0.55 * d.sc * vs, 2.2 * d.sc * vs, 0.55 * d.sc * vs);
          tmpMat4.compose(tmpPos, tmpQuat, tmpScale);
          floatShardsInst.setMatrixAt(i, tmpMat4);
        }
        floatShardsInst.instanceMatrix.needsUpdate = true;
      }

      if (weatherParticles) {
        const pos = weatherParticles.geometry.attributes.position;
        for (let i = 0; i < pos.count; i++) {
          let x = pos.getX(i), y = pos.getY(i), z = pos.getZ(i);
          if (weatherKind === 'rain') {
            y -= safeDt * 18.0; x -= safeDt * 1.4;
            if (y < 0) { y = 14 + Math.random() * 2; x = (Math.random() - 0.5) * 28; }
          } else if (weatherKind === 'snow') {
            y -= safeDt * 1.85; x += Math.sin(elapsed * 1.5 + i) * safeDt * 0.85;
            if (y < 0) y = 14 + Math.random() * 2;
          } else if (weatherKind === 'embers') {
            y += safeDt * 2.2; x += Math.sin(elapsed * 2.4 + i) * safeDt * 1.25;
            if (y > 14) { y = 0.2; x = (Math.random() - 0.5) * 24; }
          }
          pos.setXYZ(i, x, y, z);
        }
        pos.needsUpdate = true;
      }

      fogBillows.forEach(b => {
        b.position.x += safeDt * b.userData.speed;
        if (b.position.x > 14) b.position.x = -14;
      });

      turnSpot.intensity += (spotTargetIntensity - turnSpot.intensity) * Math.min(1, safeDt * 5);
    }

    function getStats() {
      let meshCount = 0, instancedCount = 0;
      envRoot.traverse(o => {
        if (o.isInstancedMesh) instancedCount++;
        else if (o.isMesh) meshCount++;
      });
      return { envId: currentEnvId, meshes: meshCount, instancedMeshes: instancedCount, cachedTextures: envTexCache.size };
    }

    return {
      ENVIRONMENTS, LIGHTING_MOODS,
      buildEnvironment, applyLighting, setWeather, setTurnSpotlight,
      setPlayerSpotlight: setTurnSpotlight,
      update, getStats,
      getCurrentEnv: () => currentEnvId
    };
  }

  global.EnvSystem = { createEnvironmentSystem, ENVIRONMENTS, LIGHTING_MOODS };
})(window);
