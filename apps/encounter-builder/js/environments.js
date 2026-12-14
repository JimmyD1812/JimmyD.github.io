/* ============================================================================
   Procedural 3D Environments, Lighting Moods, Weather & Ambient Life
   8 Distinct Environments: forest, swamp, dungeon, cave, tavern, mountain,
   desert, void — with smooth cross-fade, torch flicker, fireflies & weather.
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
    day:      { bg: 0x2a3b4e, fog: 0x354a60, hemiSky: 0xdceeff, hemiGnd: 0x3a3228, hemiInt: 0.95, keyCol: 0xfff4dc, keyInt: 1.35, rimCol: 0x88b8ff, rimInt: 0.55, torchMul: 0.35 },
    dusk:     { bg: 0x261a2e, fog: 0x382236, hemiSky: 0xff9a68, hemiGnd: 0x241a28, hemiInt: 0.72, keyCol: 0xff8a4c, keyInt: 1.15, rimCol: 0x7766cc, rimInt: 0.75, torchMul: 0.9 },
    night:    { bg: 0x0b101c, fog: 0x0e1628, hemiSky: 0x4c6ea8, hemiGnd: 0x10141c, hemiInt: 0.52, keyCol: 0x88b4ff, keyInt: 0.85, rimCol: 0x5588dd, rimInt: 0.85, torchMul: 1.25 },
    torchlit: { bg: 0x120c08, fog: 0x1a110c, hemiSky: 0x9c6838, hemiGnd: 0x1c120c, hemiInt: 0.55, keyCol: 0xffaa52, keyInt: 1.10, rimCol: 0xff6622, rimInt: 0.82, torchMul: 1.5 }
  };

  function createEnvironmentSystem(THREE, scene) {
    const envRoot = new THREE.Group();
    envRoot.name = 'environment_root';
    scene.add(envRoot);

    const weatherRoot = new THREE.Group();
    weatherRoot.name = 'weather_root';
    scene.add(weatherRoot);

    // Core Lighting Rig
    const hemiLight = new THREE.HemisphereLight(0x9c6838, 0x1c120c, 0.65);
    const keyLight = new THREE.DirectionalLight(0xffaa52, 1.15);
    keyLight.position.set(8, 15, 10);
    keyLight.castShadow = true;
    keyLight.shadow.mapSize.width = 1024;
    keyLight.shadow.mapSize.height = 1024;
    keyLight.shadow.camera.near = 1;
    keyLight.shadow.camera.far = 45;
    keyLight.shadow.camera.left = -14;
    keyLight.shadow.camera.right = 14;
    keyLight.shadow.camera.top = 14;
    keyLight.shadow.camera.bottom = -14;

    const rimLight = new THREE.DirectionalLight(0x6688cc, 0.75);
    rimLight.position.set(-9, 8, -11);

    const fillLight = new THREE.PointLight(0xffaa44, 0.5, 25);
    fillLight.position.set(0, 6, 8);

    // Player Turn Spotlight (off by default, illuminates stage on PC turn)
    const turnSpot = new THREE.SpotLight(0xffe090, 0, 32, Math.PI * 0.24, 0.65, 1);
    turnSpot.position.set(0, 14, 5);
    turnSpot.target.position.set(0, 0, 0);
    scene.add(hemiLight, keyLight, rimLight, fillLight, turnSpot, turnSpot.target);

    scene.fog = new THREE.FogExp2(0x1a110c, 0.032);
    scene.background = new THREE.Color(0x120c08);

    let currentEnvId = '';
    let currentLighting = 'torchlit';
    let currentWeather = 'none';
    let torchLights = [];
    let torchFlames = [];
    let ambientMotes = [];
    let weatherParticles = null;
    let weatherKind = 'none';
    let waterPlane = null;
    let voidRings = [];
    let spotTargetIntensity = 0;

    function clearGroup(g) {
      while (g.children.length > 0) g.remove(g.children[0]);
    }

    function addProp(geo, color, pos, rot, scl, opts = {}) {
      const m = new THREE.MeshStandardMaterial({
        color,
        roughness: opts.rough !== undefined ? opts.rough : 0.85,
        metalness: opts.metal || 0.05,
        emissive: opts.emissive || 0x000000,
        emissiveIntensity: opts.emissiveIntensity || (opts.emissive ? 0.8 : 0),
        transparent: !!opts.transparent,
        opacity: opts.opacity !== undefined ? opts.opacity : 1,
        flatShading: true
      });
      const mesh = new THREE.Mesh(geo, m);
      if (pos) mesh.position.set(pos[0], pos[1], pos[2]);
      if (rot) mesh.rotation.set(rot[0], rot[1], rot[2]);
      if (scl) mesh.scale.set(scl[0], scl[1], scl[2]);
      mesh.castShadow = opts.castShadow !== false;
      mesh.receiveShadow = true;
      envRoot.add(mesh);
      return mesh;
    }

    function addTorch(x, y, z) {
      addProp(new THREE.CylinderGeometry(0.05, 0.07, 0.75, 6), 0x3a281c, [x, y - 0.35, z]);
      const fl = addProp(new THREE.ConeGeometry(0.16, 0.42, 6), 0xff8822, [x, y + 0.16, z], null, null,
        { emissive: 0xff5510, emissiveIntensity: 1.5, castShadow: false });
      const pt = new THREE.PointLight(0xff7a22, 1.8, 15, 1.5);
      pt.position.set(x, y + 0.35, z);
      envRoot.add(pt);
      torchLights.push({ light: pt, base: 1.8, phase: Math.random() * 10 });
      torchFlames.push({ mesh: fl, baseY: y + 0.16, phase: Math.random() * 10 });
    }

    function addAmbientMotes(count, color, minY, maxY, spread) {
      const geo = new THREE.OctahedronGeometry(0.06, 0);
      const mat = new THREE.MeshBasicMaterial({ color, transparent: true, opacity: 0.78 });
      for (let i = 0; i < count; i++) {
        const m = new THREE.Mesh(geo, mat);
        m.position.set((Math.random() - 0.5) * spread, minY + Math.random() * (maxY - minY), (Math.random() - 0.5) * spread - 2);
        m.userData = {
          baseX: m.position.x, baseY: m.position.y, baseZ: m.position.z,
          speed: 0.4 + Math.random() * 0.9, phase: Math.random() * Math.PI * 2
        };
        envRoot.add(m);
        ambientMotes.push(m);
      }
    }

    function buildEnvironment(envId) {
      if (envId === currentEnvId) return;
      currentEnvId = envId || 'dungeon';
      clearGroup(envRoot);
      torchLights = [];
      torchFlames = [];
      ambientMotes = [];
      waterPlane = null;
      voidRings = [];

      const floorGeo = new THREE.CircleGeometry(28, 36);

      if (currentEnvId === 'forest') {
        addProp(floorGeo, 0x26381e, [0, 0, 0], [-Math.PI / 2, 0, 0], null, { rough: 0.96, castShadow: false });
        // Ring of ancient pines & gnarled oaks framing the clearing
        const trunkGeo = new THREE.CylinderGeometry(0.28, 0.46, 4.6, 7);
        const pineGeo = new THREE.ConeGeometry(1.75, 4.4, 7);
        const oakGeo = new THREE.DodecahedronGeometry(1.85, 1);
        for (let i = 0; i < 18; i++) {
          const ang = (i / 18) * Math.PI * 2;
          const r = 8.5 + (i % 3) * 3.8;
          const x = Math.cos(ang) * r;
          const z = Math.sin(ang) * r - 3.0;
          if (z > 6 && Math.abs(x) < 5) continue; // keep camera sightline open
          addProp(trunkGeo, 0x422d1a, [x, 2.2, z]);
          if (i % 2 === 0) {
            addProp(pineGeo, 0x1d3b1e, [x, 4.6, z]);
            addProp(pineGeo, 0x264b24, [x, 6.4, z], null, [0.75, 0.75, 0.75]);
          } else {
            addProp(oakGeo, 0x2b4a22, [x, 5.2, z], null, [1.1, 0.85, 1.1]);
          }
        }
        // Mossy boulders & fallen log
        const rockGeo = new THREE.DodecahedronGeometry(0.9, 0);
        [[-5.2, 0.4, -3.5], [5.8, 0.5, -4.2], [-7.5, 0.6, 1.2], [6.4, 0.4, 2.0]].forEach(p => {
          addProp(rockGeo, 0x4c5446, p, [0.2, 0.5, 0], [1.2, 0.65, 1.0]);
        });
        addAmbientMotes(28, 0xc8ff66, 0.6, 4.2, 16);
      } else if (currentEnvId === 'swamp') {
        addProp(floorGeo, 0x222c1e, [0, -0.08, 0], [-Math.PI / 2, 0, 0], null, { rough: 0.95, castShadow: false });
        // Murky reflective bog water plane
        waterPlane = addProp(new THREE.CircleGeometry(26, 32), 0x183028, [0, 0.02, 0], [-Math.PI / 2, 0, 0], null,
          { rough: 0.14, metal: 0.35, transparent: true, opacity: 0.74, castShadow: false });
        // Muddy dry islands in center for footing
        addProp(new THREE.CylinderGeometry(5.8, 6.6, 0.18, 16), 0x323826, [0, 0.01, -0.8], null, null, { rough: 0.95, castShadow: false });
        // Dead gnarled cypress trees & reeds
        const deadTrunk = new THREE.CylinderGeometry(0.22, 0.58, 5.4, 6);
        const branch = new THREE.CylinderGeometry(0.06, 0.16, 2.4, 5);
        for (let i = 0; i < 12; i++) {
          const ang = (i / 12) * Math.PI * 2;
          const r = 7.8 + (i % 3) * 3.0;
          const x = Math.cos(ang) * r, z = Math.sin(ang) * r - 2.5;
          if (z > 5.5 && Math.abs(x) < 5) continue;
          addProp(deadTrunk, 0x3a3228, [x, 2.4, z], [(i % 2 ? 0.1 : -0.1), 0, (i % 3 - 1) * 0.12]);
          addProp(branch, 0x302922, [x + 0.7, 4.4, z], [0, 0, -0.9]);
          addProp(branch, 0x302922, [x - 0.7, 3.8, z], [0.2, 0, 0.85]);
        }
        // Glowing bog-wisps
        addAmbientMotes(24, 0x66ffcc, 0.4, 3.4, 16);
      } else if (currentEnvId === 'dungeon') {
        addProp(floorGeo, 0x2b292c, [0, 0, 0], [-Math.PI / 2, 0, 0], null, { rough: 0.88, castShadow: false });
        // Flagstone circular dais & rune ring
        addProp(new THREE.CylinderGeometry(6.8, 7.2, 0.14, 16), 0x36343a, [0, -0.02, -0.5], null, null, { rough: 0.86, castShadow: false });
        // Carved stone colonnade pillars with flickering iron wall torches!
        const pilGeo = new THREE.CylinderGeometry(0.55, 0.62, 7.2, 8);
        const capGeo = new THREE.BoxGeometry(1.5, 0.45, 1.5);
        const coords = [[-6.5, -2.5], [6.5, -2.5], [-7.5, -7.8], [7.5, -7.8], [-4.2, -10.5], [4.2, -10.5]];
        coords.forEach(([px, pz], idx) => {
          addProp(pilGeo, 0x424046, [px, 3.6, pz]);
          addProp(capGeo, 0x524e54, [px, 0.22, pz]);
          addProp(capGeo, 0x524e54, [px, 7.1, pz]);
          if (idx < 4) addTorch(px + (px < 0 ? 0.72 : -0.72), 3.4, pz + 0.35);
        });
        // Rear crypt archway & portcullis bars
        addProp(new THREE.BoxGeometry(8.5, 1.0, 1.2), 0x38363c, [0, 6.8, -10.5]);
        for (let b = -3; b <= 3; b++) {
          addProp(new THREE.CylinderGeometry(0.06, 0.06, 6.5, 6), 0x22242a, [b * 0.9, 3.2, -10.5], null, null, { metal: 0.85, rough: 0.3 });
        }
        addAmbientMotes(18, 0xffaa44, 0.5, 4.5, 14);
      } else if (currentEnvId === 'cave') {
        addProp(floorGeo, 0x2a262c, [0, 0, 0], [-Math.PI / 2, 0, 0], null, { rough: 0.95, castShadow: false });
        // Towering stalagmites & bioluminescent Underdark crystal clusters!
        const stalGeo = new THREE.ConeGeometry(1.15, 5.5, 7);
        const crysGeo = new THREE.OctahedronGeometry(0.65, 0);
        for (let i = 0; i < 14; i++) {
          const ang = (i / 14) * Math.PI * 2;
          const r = 7.8 + (i % 3) * 2.8;
          const x = Math.cos(ang) * r, z = Math.sin(ang) * r - 2.5;
          if (z > 5.5 && Math.abs(x) < 5) continue;
          addProp(stalGeo, 0x3a3642, [x, 2.4, z], null, [0.8 + (i % 3) * 0.25, 0.7 + (i % 2) * 0.5, 0.8]);
          if (i % 3 === 0) {
            const col = i % 2 === 0 ? 0x55d8ff : 0xaa55ff;
            addProp(crysGeo, col, [x * 0.82, 0.75, z * 0.82], [0.2, i, 0.3], [0.55, 1.6, 0.55], { emissive: col, emissiveIntensity: 0.9 });
            const pt = new THREE.PointLight(col, 1.1, 11);
            pt.position.set(x * 0.82, 1.4, z * 0.82);
            envRoot.add(pt);
          }
        }
        addAmbientMotes(26, 0x77eeff, 0.5, 4.8, 16);
      } else if (currentEnvId === 'tavern') {
        // Warm timber floorboards
        addProp(new THREE.BoxGeometry(26, 0.2, 26), 0x4a2e1a, [0, -0.1, 0], null, null, { rough: 0.82, castShadow: false });
        // Rear stone hearth fireplace + timber wall beams
        addProp(new THREE.BoxGeometry(24, 9.5, 0.6), 0x3c281c, [0, 4.6, -9.5], null, null, { rough: 0.9 });
        addProp(new THREE.BoxGeometry(5.2, 4.2, 1.4), 0x524c48, [0, 2.1, -8.8], null, null, { rough: 0.92 });
        addProp(new THREE.BoxGeometry(2.6, 1.8, 0.8), 0x160e0a, [0, 1.0, -8.3], null, null, { rough: 0.95 });
        addTorch(-0.5, 1.0, -8.1);
        addTorch(0.5, 1.0, -8.1);
        // Timber posts, oak tables & ale barrels
        const postGeo = new THREE.BoxGeometry(0.55, 9, 0.55);
        [[-7.5, -5.5], [7.5, -5.5], [-7.5, 1.5], [7.5, 1.5]].forEach(([px, pz]) => {
          addProp(postGeo, 0x382214, [px, 4.5, pz]);
          addTorch(px + (px < 0 ? 0.5 : -0.5), 3.6, pz);
        });
        const barrelGeo = new THREE.CylinderGeometry(0.45, 0.42, 1.05, 10);
        [[-5.8, 0.52, -6.5], [-4.8, 0.52, -7.2], [5.8, 0.52, -6.5], [6.4, 0.52, -5.4]].forEach(p => {
          addProp(barrelGeo, 0x5c381e, p);
        });
        // Tavern round tables on sides
        [[-5.5, -2.0], [5.5, -2.0]].forEach(([tx, tz]) => {
          addProp(new THREE.CylinderGeometry(1.1, 1.1, 0.12, 12), 0x623b20, [tx, 0.95, tz]);
          addProp(new THREE.CylinderGeometry(0.16, 0.22, 0.92, 8), 0x422614, [tx, 0.46, tz]);
        });
        addAmbientMotes(22, 0xffaa44, 0.5, 4.2, 14);
      } else if (currentEnvId === 'mountain') {
        addProp(floorGeo, 0x4c4e54, [0, 0, 0], [-Math.PI / 2, 0, 0], null, { rough: 0.94, castShadow: false });
        // Jagged craggy cliff walls & snow-capped peaks framing narrow mountain pass
        const peakGeo = new THREE.ConeGeometry(3.6, 11.5, 6);
        const snowGeo = new THREE.ConeGeometry(1.45, 3.8, 6);
        const coords = [[-9.5, -3], [9.5, -3], [-11, -9], [11, -9], [-5.5, -13], [5.5, -13], [0, -16]];
        coords.forEach(([x, z], i) => {
          const h = 0.8 + (i % 3) * 0.35;
          addProp(peakGeo, 0x464a52, [x, 4.5 * h, z], [0, i * 0.7, 0], [1.1, h, 1.1]);
          addProp(snowGeo, 0xdce6f0, [x, 8.2 * h, z], [0, i * 0.7, 0], [1.1, h, 1.1]);
        });
        addAmbientMotes(24, 0xdceeff, 0.8, 5.5, 18);
      } else if (currentEnvId === 'desert') {
        addProp(floorGeo, 0xc29a5c, [0, 0, 0], [-Math.PI / 2, 0, 0], null, { rough: 0.94, castShadow: false });
        // Rolling sand dunes, weathered obelisks & giant sun-bleached rib-bones!
        const duneGeo = new THREE.SphereGeometry(5.5, 14, 8);
        [[-10, -2.2, -9], [11, -2.4, -10], [0, -2.6, -15]].forEach(p => {
          addProp(duneGeo, 0xb88e4e, p, null, [1.6, 0.45, 1.1], { castShadow: false });
        });
        const obGeo = new THREE.CylinderGeometry(0.45, 0.72, 6.2, 4);
        [[-6.8, 3.0, -5.5], [7.2, 2.4, -6.8]].forEach((p, i) => {
          addProp(obGeo, 0x9c8258, p, [i ? 0.14 : 0, Math.PI / 4, i ? -0.18 : 0.06]);
        });
        // Sun-bleached leviathan ribs protruding from sand
        const ribGeo = new THREE.TorusGeometry(2.2, 0.14, 6, 14, Math.PI * 0.62);
        for (let r = 0; r < 4; r++) {
          addProp(ribGeo, 0xe4dac4, [5.8 + r * 0.5, 0.2, -2.2 - r * 0.9], [0, -0.5, 0.25]);
        }
        addAmbientMotes(20, 0xf6d888, 0.4, 3.8, 16);
      } else {
        // 'void' — Obsidian arcane stage with floating glowing rune rings & starfield dust
        addProp(new THREE.CylinderGeometry(7.2, 7.6, 0.22, 32), 0x14121e, [0, -0.11, 0], null, null, { rough: 0.18, metal: 0.65, castShadow: false });
        const ringMat = new THREE.MeshBasicMaterial({ color: 0xc89a42, transparent: true, opacity: 0.68 });
        const r1 = new THREE.Mesh(new THREE.TorusGeometry(6.8, 0.05, 6, 48), ringMat);
        r1.rotation.x = Math.PI / 2; r1.position.y = 0.04;
        const r2 = new THREE.Mesh(new THREE.TorusGeometry(9.6, 0.04, 6, 48), new THREE.MeshBasicMaterial({ color: 0x6e54cc, transparent: true, opacity: 0.42 }));
        r2.rotation.set(Math.PI / 2 + 0.15, 0, 0.1); r2.position.y = 2.6;
        envRoot.add(r1, r2);
        voidRings.push(r1, r2);
        addAmbientMotes(42, 0xaa88ff, 0.5, 7.5, 22);
      }

      applyLighting(currentLighting);
    }

    function applyLighting(mood) {
      currentLighting = mood || 'torchlit';
      const p = LIGHTING_MOODS[currentLighting] || LIGHTING_MOODS.torchlit;
      const isVoid = currentEnvId === 'void';
      const bgHex = isVoid ? 0x06060d : p.bg;
      const fogHex = isVoid ? 0x080814 : p.fog;
      scene.background.setHex(bgHex);
      scene.fog.color.setHex(fogHex);
      scene.fog.density = currentWeather === 'fog' ? 0.072 : (isVoid ? 0.018 : 0.030);
      hemiLight.color.setHex(p.hemiSky);
      hemiLight.groundColor.setHex(p.hemiGnd);
      hemiLight.intensity = p.hemiInt;
      keyLight.color.setHex(p.keyCol);
      keyLight.intensity = p.keyInt;
      rimLight.color.setHex(p.rimCol);
      rimLight.intensity = p.rimInt;
      torchLights.forEach(t => { t.base = 1.9 * p.torchMul; });
    }

    function setWeather(weather) {
      currentWeather = weather || 'none';
      clearGroup(weatherRoot);
      weatherParticles = null;
      weatherKind = currentWeather;
      scene.fog.density = currentWeather === 'fog' ? 0.072 : (currentEnvId === 'void' ? 0.018 : 0.030);
      if (currentWeather === 'none' || currentWeather === 'fog') return;

      const count = currentWeather === 'rain' ? 420 : (currentWeather === 'snow' ? 280 : 180);
      const positions = new Float32Array(count * 3);
      for (let i = 0; i < count; i++) {
        positions[i * 3] = (Math.random() - 0.5) * 26;
        positions[i * 3 + 1] = Math.random() * 14;
        positions[i * 3 + 2] = (Math.random() - 0.5) * 22;
      }
      const geo = new THREE.BufferGeometry();
      geo.setAttribute('position', new THREE.BufferAttribute(positions, 3));
      const col = currentWeather === 'rain' ? 0x99ccff : (currentWeather === 'snow' ? 0xf0f6ff : 0xff6a18);
      const size = currentWeather === 'rain' ? 0.14 : (currentWeather === 'snow' ? 0.18 : 0.16);
      const mat = new THREE.PointsMaterial({ color: col, size, transparent: true, opacity: 0.78 });
      weatherParticles = new THREE.Points(geo, mat);
      weatherRoot.add(weatherParticles);
    }

    function setPlayerSpotlight(active) {
      spotTargetIntensity = active ? 2.6 : 0;
    }

    function update(dt, elapsed) {
      const safeDt = Math.min(dt, 0.05);
      // Torch flicker
      torchLights.forEach(t => {
        t.light.intensity = t.base * (0.85 + Math.sin(elapsed * 11 + t.phase) * 0.10 + Math.sin(elapsed * 23 + t.phase) * 0.05);
      });
      torchFlames.forEach(f => {
        const s = 0.88 + Math.sin(elapsed * 14 + f.phase) * 0.18;
        f.mesh.scale.set(s, 0.9 + Math.cos(elapsed * 17 + f.phase) * 0.22, s);
      });
      // Ambient fireflies / dust / wisps
      ambientMotes.forEach(m => {
        const u = m.userData;
        m.position.x = u.baseX + Math.sin(elapsed * u.speed + u.phase) * 0.85;
        m.position.y = u.baseY + Math.cos(elapsed * u.speed * 0.8 + u.phase) * 0.45;
      });
      // Void rings gentle spin
      voidRings.forEach((r, i) => { r.rotation.z += safeDt * (i === 0 ? 0.15 : -0.25); });
      // Swamp water shimmer
      if (waterPlane) waterPlane.position.y = 0.02 + Math.sin(elapsed * 1.4) * 0.015;
      // Smooth spotlight transition
      turnSpot.intensity += (spotTargetIntensity - turnSpot.intensity) * Math.min(1, safeDt * 4.5);

      // Weather particles
      if (weatherParticles) {
        const pos = weatherParticles.geometry.attributes.position.array;
        for (let i = 0; i < pos.length; i += 3) {
          if (weatherKind === 'rain') {
            pos[i + 1] -= safeDt * 18;
            pos[i] -= safeDt * 1.8;
            if (pos[i + 1] < 0) pos[i + 1] = 14;
          } else if (weatherKind === 'snow') {
            pos[i + 1] -= safeDt * 2.1;
            pos[i] += Math.sin(elapsed + i) * safeDt * 0.8;
            if (pos[i + 1] < 0) pos[i + 1] = 14;
          } else if (weatherKind === 'embers') {
            pos[i + 1] += safeDt * 2.4;
            pos[i] += Math.sin(elapsed * 1.6 + i) * safeDt * 1.1;
            if (pos[i + 1] > 14) pos[i + 1] = 0.1;
          }
        }
        weatherParticles.geometry.attributes.position.needsUpdate = true;
      }
    }

    return {
      buildEnvironment,
      applyLighting,
      setWeather,
      setPlayerSpotlight,
      update
    };
  }

  global.EnvSystem = { createEnvironmentSystem, ENVIRONMENTS, LIGHTING_MOODS };
})(window);
