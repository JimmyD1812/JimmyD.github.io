/* ============================================================================
   Procedural 3D Monster Models: A – B (65 Monsters, #001–#065)
   Every monster has its own individually specified silhouette & anatomy.
   ============================================================================ */
(function (global) {
  'use strict';
  const M = global.MONSTER_MODELS = global.MONSTER_MODELS || {};

  // 001: Aarakocra Aeromancer — avian storm-mage with golden crest, wind-orbs & storm staff
  M["Aarakocra Aeromancer"] = (K) => K.buildHumanoid({
    name: "Aarakocra Aeromancer", size: "Medium", headType: "beak", crest: true,
    skinColor: 0xd8c8a8, armorColor: 0x3b6088, clothColor: 0x1e3858, accentColor: 0xe8b838,
    eyeColor: 0x66e0ff, lowerBody: "robe", wings: "feathered", wingSpan: 2.35, wingColor: 0xdfd8c8, wingBoneColor: 0x8a6d48,
    rightWeapon: "staff", weaponColor: 0x62d8ff, weaponGlow: 0x38b8ff, leftWeapon: "orb", leftWeaponColor: 0x80eaff, leftWeaponGlow: 0x48c8ff,
    floating: true, flyHeight: 0.45, width: 0.92, heightMul: 1.06
  });

  // 002: Aarakocra Skirmisher — lean raptor scout with crimson plumage, talons & javelin
  M["Aarakocra Skirmisher"] = (K) => K.buildHumanoid({
    name: "Aarakocra Skirmisher", size: "Medium", headType: "beak", earTufts: true,
    skinColor: 0xa65032, armorColor: 0x6e4a2e, clothColor: 0x8b3a22, accentColor: 0xd9a83c,
    eyeColor: 0xffcc22, footEnd: "claw", armEnd: "claw", digitigrade: true,
    wings: "feathered", wingSpan: 2.1, wingColor: 0xb85830, wingBoneColor: 0x5c2e1c,
    rightWeapon: "spear", weaponColor: 0xc2c8d0, width: 0.88, heightMul: 0.98
  });

  // 003: Aboleth — sculpted streamlined aquatic aberration with 3 vertical glowing slit eyes, undulating dorsal sails & 4 sweeping curved tendrils
  M["Aboleth"] = (K) => {
    const rig = K.createRig("Aboleth");
    const skin = K.mat(0x2f5e56, { rough: 0.24, metal: 0.18 });
    const belly = K.mat(0x88bca0, { rough: 0.28 });
    const finM = K.mat(0x1f4442, { rough: 0.35, doubleSided: true });
    const eyeM = K.mat(0xff2838, { emissive: 0xff1822, emissiveIntensity: 1.1 });
    rig.floating = true; rig.flyHeight = 0.68;
    // Sleek sculpted manta-eel torso (LatheGeometry)
    const bodyGeo = K.lathe([[0.01, -1.2], [0.22, -0.92], [0.46, -0.35], [0.68, 0.28], [0.76, 0.72], [0.58, 1.08], [0.01, 1.24]], 18, { squashZ: 0.62 });
    K.add(rig.body, bodyGeo, skin, [0, 0.85, 0.25], [Math.PI / 2, 0, 0]);
    K.add(rig.body, bodyGeo, belly, [0, 0.66, 0.25], [Math.PI / 2, 0, 0], [0.84, 0.90, 0.55]);
    // Sculpted head with 3 vertical crimson slit eyes + recessed brow ridges
    const head = K.grp('head'); head.position.set(0, 0.94, 1.38);
    K.add(head, K.sculptedSphere(0.46, 14, 10, 'organic', 0.08), skin, [0, 0, 0], null, [1.22, 0.85, 1.15]);
    for (let i = 0; i < 3; i++) {
      K.addDetailedEye(head, 0.088, eyeM, [0, 0.20 - i * 0.14, 0.45], { slit: true });
    }
    const jaw = K.grp('jaw'); jaw.position.set(0, -0.22, 0.15);
    K.add(jaw, K.G.sphere(0.32, 10, 8), belly, [0, -0.05, 0.22], null, [1.25, 0.42, 1.1]);
    head.add(jaw); rig.body.add(head); rig.head = head; rig.jaw = jaw;
    // Sweeping scalloped dorsal fin sail + lateral pectoral fins
    for (let i = 0; i < 6; i++) {
      K.add(rig.body, K.G.featherBlade(), finM, [0, 1.28 - i * 0.05, 0.92 - i * 0.36], [-0.52, Math.PI / 2, 0], [0.42, 0.68 - i * 0.06, 0.35]);
    }
    for (const sx of [-1, 1]) {
      K.add(rig.body, K.G.featherBlade(), finM, [sx * 0.66, 0.78, 0.55], [0.3, -sx * 0.5, -sx * 1.35], [0.65, 0.95, 0.4]);
    }
    // 4 long lashing organic tentacles
    for (let i = 0; i < 4; i++) {
      const sx = i < 2 ? -1 : 1;
      const zo = (i % 2) * 0.38;
      const tn = K.makeChain(6, 0.095, 0.022, 0.36, skin, { dir: [sx * 0.52, -0.16, 0.65], rings: true, tip: 'stinger', tipMat: eyeM, name: 'tent_' + i });
      tn.position.set(sx * 0.62, 0.70, 0.58 - zo);
      rig.body.add(tn); rig.tentacles.push(tn);
    }
    const tail = K.makeChain(6, 0.38, 0.07, 0.46, skin, { dir: [0, 0, -1], spines: true, spineMat: finM, tip: 'fin', tipMat: finM, name: 'tail' });
    tail.position.set(0, 0.80, -0.75);
    rig.body.add(tail); rig.tail = tail;
    return K.finalize(rig, "Large");
  };

  // 004: Air Elemental — REBUILT swirling living tornado vortex: 7 stacked counter-spinning spiral wind-rings narrowing downward, orbiting debris, storm-cloud arms & crackling storm visage (NO cone!)
  M["Air Elemental"] = (K) => {
    const rig = K.createRig("Air Elemental");
    const mist = K.mat(0xcce8fa, { rough: 0.24, transparent: true, opacity: 0.48, emissive: 0x5599cc, emissiveIntensity: 0.38, tex: 'none', doubleSided: true });
    const cloud = K.mat(0xeef8ff, { rough: 0.32, transparent: true, opacity: 0.72, emissive: 0x77bbee, emissiveIntensity: 0.45, tex: 'none' });
    const windArc = K.mat(0xf4fcff, { rough: 0.14, transparent: true, opacity: 0.84, emissive: 0x99ddff, emissiveIntensity: 0.72, tex: 'none' });
    const debrisM = K.mat(0x525864, { rough: 0.86, tex: 'stone' });
    const eyeM = K.mat(0xffffff, { emissive: 0x99eeff, emissiveIntensity: 1.45, tex: 'none' });
    rig.floating = true; rig.flyHeight = 0.28;

    // 7 stacked tilted spinning tornado spiral rings narrowing downward into a whipping vortex funnel!
    const vortexRings = [];
    for (let i = 0; i < 7; i++) {
      const u = i / 6; // 0 = narrow funnel tip at bottom, 1 = wide thunderhead shoulder cloud at top
      const r = 0.14 + Math.pow(u, 1.15) * 0.78;
      const y = 0.16 + u * 1.92;
      const ringGrp = K.grp('vortexRing_' + i);
      ringGrp.position.set(0, y, 0);
      // Partial wind-stream arc + wispy cloud band + orbiting rock/leaf debris
      K.add(ringGrp, K.G.torus(r, 0.052 + u * 0.045, 5, 14, Math.PI * 1.65), i % 2 === 0 ? windArc : mist, [0, 0, 0], [Math.PI / 2 + 0.18, 0, i * 0.9]);
      K.add(ringGrp, K.G.torus(r * 0.74, 0.065 + u * 0.055, 5, 11, Math.PI * 1.25), cloud, [0, 0.04, 0], [Math.PI / 2 - 0.14, 0, i * 0.9 + 2.2]);
      if (i >= 1 && i <= 5) {
        K.add(ringGrp, K.G.oct(0.065 + u * 0.035, 0), debrisM, [r * 1.18, 0.06, 0], [i, i * 0.7, 0]);
        K.add(ringGrp, K.G.featherBlade(), mist, [-r * 1.05, 0.0, 0], [0.4, 0, Math.PI / 2], [0.24, 0.36 + u * 0.25, 0.2]);
      }
      rig.body.add(ringGrp);
      rig.animatedParts.push(ringGrp);
      vortexRings.push({ grp: ringGrp, baseY: y, u, idx: i });
    }

    // Translucent wispy storm-cloud thunderhead visage
    const head = K.grp('head'); head.position.set(0, 2.38, 0.14);
    K.add(head, K.sculptedSphere(0.42, 10, 8, 'foliage', 0.18), cloud, [0, 0.02, 0], null, [1.08, 0.88, 1.02]);
    K.add(head, K.sculptedSphere(0.28, 8, 6, 'foliage', 0.16), mist, [-0.26, 0.18, -0.06]);
    K.add(head, K.sculptedSphere(0.28, 8, 6, 'foliage', 0.16), mist, [0.26, 0.18, -0.06]);
    K.addDetailedEye(head, 0.088, eyeM, [-0.15, 0.06, 0.34], { noPupil: true, noSocket: true, lean: true });
    K.addDetailedEye(head, 0.088, eyeM, [0.15, 0.06, 0.34], { noPupil: true, noSocket: true, lean: true });
    rig.body.add(head); rig.head = head;

    // Swirling storm-cloud & debris cyclone arms (mapped to rig.leftArm / rig.rightArm!)
    const buildWindArm = (side, name) => {
      const a = K.makeCurvedTentacle([
        [0, 0, 0], [side * 0.42, -0.10, 0.22], [side * 0.88, -0.22, 0.48], [side * 1.18, 0.06, 0.72]
      ], 0.20, 0.032, cloud, { rings: 4, name });
      K.add(a, K.sculptedSphere(0.24, 8, 6, 'foliage', 0.18), mist, [side * 0.38, -0.06, 0.20]);
      K.add(a, K.G.oct(0.08, 0), debrisM, [side * 0.85, -0.14, 0.46]);
      return a;
    };
    const aL = buildWindArm(-1, 'leftArm'); aL.position.set(-0.74, 1.98, 0);
    const aR = buildWindArm(1, 'rightArm');  aR.position.set(0.74, 1.98, 0);
    rig.body.add(aL, aR); rig.leftArm = aL; rig.rightArm = aR;

    // Live tornado spin + vortex precession in idle & combat!
    rig.onUpdate = (t) => {
      for (let i = 0; i < vortexRings.length; i++) {
        const vr = vortexRings[i];
        const speed = 5.4 - vr.u * 2.2; // tighter bottom spins faster like a real tornado!
        vr.grp.rotation.y = t * speed * (vr.idx % 2 === 0 ? 1 : -0.78) + vr.idx;
        const wobble = (1.1 - vr.u * 0.7) * 0.12;
        vr.grp.position.x = Math.sin(t * 2.8 + vr.idx * 0.85) * wobble;
        vr.grp.position.z = Math.cos(t * 2.5 + vr.idx * 0.85) * wobble;
      }
      windArc.emissiveIntensity = 0.65 + Math.sin(t * 9.0) * 0.22;
    };
    return K.finalize(rig, "Large");
  };

  // 005: Animal Lord — celestial apex beast-avatar with golden stag antlers, radiant halo & lion mane
  M["Animal Lord"] = (K) => K.buildHumanoid({
    name: "Animal Lord", size: "Medium", headType: "beast", hornStyle: "antlers", hornLen: 1.1, hornColor: 0xf4d262,
    skinColor: 0xd4a44a, armorColor: 0xf0e4c8, clothColor: 0x2d6840, accentColor: 0xffd24a, eyeColor: 0xfff6aa,
    armEnd: "claw", footEnd: "claw", cape: true, pauldrons: true, wings: "energy", wingSpan: 2.2, wingColor: 0xffe488, wingGlow: 0xffbb33,
    tail: true, tailTip: "flame", width: 1.15, heightMul: 1.16,
    extraFn: (rig, torso, ctx) => {
      K.add(torso, K.G.torus(0.55, 0.04, 6, 20), K.mat(0xffe888, { emissive: 0xffcc33, emissiveIntensity: 1.0 }), [0, ctx.torsoH + 0.55, -0.15]);
    }
  });

  // 006: Animated Armor — hollow steel full plate with glowing sapphire visor & greatsword
  M["Animated Armor"] = (K) => K.buildHumanoid({
    name: "Animated Armor", size: "Medium", helm: "knight", helmColor: 0x7c8490, helmMetal: 0.85,
    skinColor: 0x1a1c22, armorColor: 0x86909c, armorMetal: 0.86, armorRough: 0.28, clothColor: 0x3b4450, accentColor: 0xc2a858,
    eyeColor: 0x55d8ff, pauldrons: true, spikedPauldrons: true, rightWeapon: "greatsword", weaponColor: 0xc8d2de, width: 1.12, heightMul: 1.04
  });

  // 007: Animated Broom — floating gnarled wooden broom with flared straw bristle skirt
  M["Animated Broom"] = (K) => {
    const rig = K.createRig("Animated Broom");
    const wood = K.mat(0x6e4724, { rough: 0.85 });
    const straw = K.mat(0xd4b25c, { rough: 0.9 });
    const band = K.mat(0x883222, { rough: 0.6 });
    rig.floating = true; rig.flyHeight = 0.28;
    K.add(rig.body, K.G.cyl(0.055, 0.065, 1.65, 8), wood, [0, 1.15, 0], [0.18, 0, 0.08]);
    K.add(rig.body, K.G.torus(0.11, 0.032, 6, 12), band, [-0.04, 0.45, -0.08], [Math.PI / 2, 0, 0]);
    K.add(rig.body, K.G.cone(0.32, 0.65, 11), straw, [-0.05, 0.24, -0.10]);
    for (let i = 0; i < 8; i++) {
      const ang = (i / 8) * Math.PI * 2;
      K.add(rig.body, K.G.cyl(0.015, 0.035, 0.56, 5), straw, [-0.05 + Math.cos(ang) * 0.16, 0.18, -0.10 + Math.sin(ang) * 0.16], [Math.sin(ang) * 0.3, 0, -Math.cos(ang) * 0.3]);
    }
    const head = K.grp('head'); head.position.set(0.05, 1.92, 0.12);
    K.add(head, K.G.oct(0.10, 0), K.mat(0x66ccff, { emissive: 0x3399ff, emissiveIntensity: 0.9 }), [0, 0, 0]);
    rig.body.add(head); rig.head = head;
    return K.finalize(rig, "Small");
  };

  // 008: Animated Flying Sword — levitating rune-etched broadsword with arcane aura ring
  M["Animated Flying Sword"] = (K) => {
    const rig = K.createRig("Animated Flying Sword");
    const blade = K.mat(0xd4dce8, { metal: 0.9, rough: 0.18, emissive: 0x3355aa, emissiveIntensity: 0.35 });
    const hilt = K.mat(0xd4a438, { metal: 0.85, rough: 0.25 });
    const gem = K.mat(0x44ccff, { emissive: 0x44ccff, emissiveIntensity: 1.0 });
    rig.floating = true; rig.flyHeight = 0.65;
    const armPivot = K.grp('rightArm');
    const sw = K.makeWeapon("greatsword", blade, hilt, 1.05);
    sw.rotation.set(0.28, 0, 0.12);
    armPivot.add(sw);
    rig.body.add(armPivot); rig.weapons.push(sw); rig.rightArm = armPivot;
    K.add(rig.body, K.G.oct(0.12, 0), gem, [0, 0.22, 0.05]);
    K.add(rig.body, K.G.torus(0.45, 0.02, 6, 20), gem, [0, 0.72, 0], [0.5, 0.4, 0]);
    return K.finalize(rig, "Small");
  };

  // 009: Animated Rug of Smothering — arched crimson-and-gold woven carpet with corner tassels
  M["Animated Rug of Smothering"] = (K) => {
    const rig = K.createRig("Animated Rug of Smothering");
    const fabric = K.mat(0x881c24, { rough: 0.88, doubleSided: true });
    const trim = K.mat(0xd8a840, { rough: 0.65, metal: 0.25 });
    const inner = K.mat(0x283658, { rough: 0.85 });
    // Arched rearing carpet wave (5 articulated segments)
    const wave = K.grp('head');
    for (let i = 0; i < 6; i++) {
      const y = 0.12 + Math.sin(i * 0.55) * 0.85 + i * 0.22;
      const z = -0.85 + i * 0.36;
      const rx = -0.35 + i * 0.24;
      K.add(i > 2 ? wave : rig.body, K.G.box(1.55, 0.07, 0.44), fabric, [0, y, z], [rx, 0, 0]);
      K.add(i > 2 ? wave : rig.body, K.G.box(1.18, 0.08, 0.26), i % 2 === 0 ? trim : inner, [0, y + 0.01, z], [rx, 0, 0]);
    }
    // Golden corner tassels
    for (const sx of [-0.72, 0.72]) {
      K.add(wave, K.G.cone(0.08, 0.26, 5), trim, [sx, 1.85, 1.05], [1.2, 0, 0]);
      K.add(rig.body, K.G.cone(0.08, 0.26, 5), trim, [sx, 0.14, -1.05], [-1.3, 0, 0]);
    }
    rig.body.add(wave); rig.head = wave;
    return K.finalize(rig, "Large");
  };

  // 010: Ankheg — 6-legged chitinous burrowing insectoid with huge serrated mandibles & antennae
  M["Ankheg"] = (K) => K.buildQuadruped({
    name: "Ankheg", size: "Large", skinColor: 0x6b4a26, accentColor: 0x9c7234, eyeColor: 0x221a10,
    rough: 0.42, metal: 0.2, width: 1.08, length: 2.05, legLen: 0.75, legPairs: 3, footEnd: "claw",
    armorPlates: true, tailSegs: 4, tailTip: "spikes", snoutLen: 0.55, hornStyle: "none",
    extraFn: (rig, ctx) => {
      // Huge curved mandibles + whip antennae
      const mandM = K.mat(0x3a2412, { rough: 0.35 });
      for (const sx of [-1, 1]) {
        K.add(rig.head, K.G.cone(0.11, 0.75, 5), mandM, [sx * 0.28, -0.05, 0.72], [1.45, -sx * 0.42, 0]);
        K.add(rig.head, K.G.cyl(0.018, 0.032, 0.95, 5), ctx.accent, [sx * 0.18, 0.42, 0.38], [0.65, 0, -sx * 0.45]);
      }
    }
  });

  // 011: Arcanaloth — jackal-headed fiend archmage in regal crimson-gold robes with arcane tome & staff
  M["Arcanaloth"] = (K) => K.buildHumanoid({
    name: "Arcanaloth", size: "Medium", headType: "beast", hornStyle: "ears", snoutLen: 0.92,
    skinColor: 0x5c422c, armorColor: 0x681c28, clothColor: 0x42101a, accentColor: 0xe0b240, eyeColor: 0xff9922,
    lowerBody: "robe", cape: true, collar: true, armEnd: "claw",
    rightWeapon: "staff", weaponColor: 0xd855ff, weaponGlow: 0xaa33ff, leftWeapon: "tome", leftWeaponColor: 0xf4e4b8,
    tail: true, tailTip: "none", width: 0.96, heightMul: 1.12
  });

  // 012: Arch-hag — towering twisted fey monarch with antlered branch-crown, hunched shawl & cauldron-staff
  M["Arch-hag"] = (K) => K.buildHumanoid({
    name: "Arch-hag", size: "Large", skinColor: 0x5b6c5a, armorColor: 0x2e2236, clothColor: 0x1d1624, accentColor: 0x98e060,
    eyeColor: 0xccff44, hairColor: 0xd0d4cc, lowerBody: "robe", cape: true, hunch: 0.24, armEnd: "claw", armLenMul: 1.18,
    rightWeapon: "staff", weaponColor: 0x98ff44, weaponGlow: 0x66dd22, leftWeapon: "orb", leftWeaponColor: 0xcc44ff, leftWeaponGlow: 0xaa22ff,
    width: 1.12, heightMul: 1.18,
    extraFn: (rig, torso, ctx) => {
      const br = K.mat(0x3a2a1c, { rough: 0.9 });
      for (const sx of [-1, 1]) {
        K.add(rig.head, K.G.cyl(0.03, 0.06, 0.85, 5), br, [sx * 0.28, 0.55, -0.05], [-0.25, 0, -sx * 0.52]);
        K.add(rig.head, K.G.cone(0.03, 0.42, 4), br, [sx * 0.52, 0.82, 0.08], [0.4, 0, -sx * 0.2]);
      }
    }
  });

  // 013: Assassin — hooded shadowy killer in tight dark leather, scarf mask, twin envenomed blades
  M["Assassin"] = (K) => K.buildHumanoid({
    name: "Assassin", size: "Medium", helm: "hood", helmColor: 0x1c1c24, skinColor: 0x36343c,
    armorColor: 0x22202a, clothColor: 0x3c161e, accentColor: 0x62d848, eyeColor: 0xd8e8ff,
    cape: true, rightWeapon: "dagger", weaponColor: 0x55dd44, weaponGlow: 0x33aa22,
    leftWeapon: "dagger", leftWeaponColor: 0x55dd44, leftWeaponGlow: 0x33aa22, width: 0.90, heightMul: 1.02
  });

  // 014: Awakened Shrub — low leafy animated bush with root-feet and berry eyes
  M["Awakened Shrub"] = (K) => {
    const rig = K.createRig("Awakened Shrub");
    const leaf1 = K.mat(0x3a6e2e, { rough: 0.88 });
    const leaf2 = K.mat(0x528836, { rough: 0.85 });
    const bark = K.mat(0x4c341e, { rough: 0.92 });
    const berry = K.mat(0xd8322c, { emissive: 0x551010, emissiveIntensity: 0.4 });
    K.add(rig.body, K.G.dod(0.45, 1), leaf1, [0, 0.56, 0], null, [1.2, 0.9, 1.1]);
    K.add(rig.body, K.G.dod(0.32, 0), leaf2, [-0.28, 0.68, 0.14]);
    K.add(rig.body, K.G.dod(0.34, 0), leaf2, [0.28, 0.64, -0.10]);
    K.add(rig.body, K.G.dod(0.28, 0), leaf1, [0, 0.88, 0.05]);
    const head = K.grp('head'); head.position.set(0, 0.62, 0.36);
    K.add(head, K.G.sphere(0.06, 6, 5), berry, [-0.14, 0.04, 0.08]);
    K.add(head, K.G.sphere(0.06, 6, 5), berry, [0.14, 0.04, 0.08]);
    rig.body.add(head); rig.head = head;
    const aL = K.makeChain(3, 0.06, 0.02, 0.18, bark, { dir: [-0.8, 0.2, 0.4], name: 'leftArm' });
    const aR = K.makeChain(3, 0.06, 0.02, 0.18, bark, { dir: [0.8, 0.2, 0.4], name: 'rightArm' });
    aL.position.set(-0.38, 0.52, 0.12); aR.position.set(0.38, 0.52, 0.12);
    rig.body.add(aL, aR); rig.leftArm = aL; rig.rightArm = aR;
    for (let i = 0; i < 4; i++) {
      const ang = (i / 4) * Math.PI * 2 + 0.4;
      K.add(rig.body, K.G.cyl(0.06, 0.04, 0.32, 5), bark, [Math.cos(ang) * 0.25, 0.15, Math.sin(ang) * 0.25], [0, 0, -Math.cos(ang) * 0.3]);
    }
    return K.finalize(rig, "Small");
  };

  // 015: Awakened Tree — towering gnarled oak with root-legs, bark face & lush autumn/green canopy
  M["Awakened Tree"] = (K) => {
    const rig = K.createRig("Awakened Tree");
    const bark = K.mat(0x4b3520, { rough: 0.94 });
    const foliage = K.mat(0x3a6428, { rough: 0.88 });
    const foliage2 = K.mat(0x547e32, { rough: 0.86 });
    const eyeM = K.mat(0xffee66, { emissive: 0xffaa22, emissiveIntensity: 0.85 });
    K.add(rig.body, K.G.cyl(0.42, 0.62, 2.2, 9), bark, [0, 1.45, 0]);
    const lL = K.makeLimb(0.95, 0.22, 0.15, bark, { end: 'claw', name: 'leftLeg' });
    const lR = K.makeLimb(0.95, 0.22, 0.15, bark, { end: 'claw', name: 'rightLeg' });
    lL.position.set(-0.38, 0.92, 0); lR.position.set(0.38, 0.92, 0);
    rig.body.add(lL, lR); rig.leftLeg = lL; rig.rightLeg = lR;
    const aL = K.makeLimb(1.35, 0.18, 0.08, bark, { end: 'claw', name: 'leftArm' });
    const aR = K.makeLimb(1.35, 0.18, 0.08, bark, { end: 'claw', name: 'rightArm' });
    aL.position.set(-0.56, 2.1, 0); aR.position.set(0.56, 2.1, 0);
    aL.rotation.z = 0.6; aR.rotation.z = -0.6;
    rig.body.add(aL, aR); rig.leftArm = aL; rig.rightArm = aR;
    const head = K.grp('head'); head.position.set(0, 1.95, 0.44);
    K.add(head, K.G.sphere(0.08, 7, 6), eyeM, [-0.18, 0.12, 0]);
    K.add(head, K.G.sphere(0.08, 7, 6), eyeM, [0.18, 0.12, 0]);
    const jaw = K.grp('jaw'); jaw.position.set(0, -0.14, 0);
    K.add(jaw, K.G.box(0.36, 0.14, 0.18), bark, [0, -0.05, 0]);
    head.add(jaw); rig.body.add(head); rig.head = head; rig.jaw = jaw;
    // Crown canopy clusters
    const clumps = [[0, 2.95, 0, 0.95], [-0.75, 2.65, 0.2, 0.68], [0.78, 2.7, -0.15, 0.72], [0.1, 3.25, -0.25, 0.65], [-0.35, 2.85, -0.55, 0.6]];
    clumps.forEach(([x, y, z, r], i) => K.add(rig.body, K.G.dod(r, 1), i % 2 === 0 ? foliage : foliage2, [x, y, z]));
    return K.finalize(rig, "Huge");
  };

  // 016: Axe Beak — tall flightless terror-bird with giant wedge-shaped hatchet beak & long running legs
  M["Axe Beak"] = (K) => {
    const rig = K.createRig("Axe Beak");
    const feather = K.mat(0x52463a, { rough: 0.85 });
    const neckM = K.mat(0x7c6a52, { rough: 0.8 });
    const beakM = K.mat(0x9a9c94, { rough: 0.38, metal: 0.25 });
    const legM = K.mat(0xb88c38, { rough: 0.6 });
    const eyeM = K.mat(0xffaa11, { emissive: 0xff8800, emissiveIntensity: 0.8 });
    K.add(rig.body, K.G.sphere(0.55, 10, 8), feather, [0, 1.15, 0], null, [0.85, 0.95, 1.35]);
    const lL = K.makeLimb(1.15, 0.12, 0.075, legM, { end: 'claw', bendAngle: 0.35, name: 'leftLeg' });
    const lR = K.makeLimb(1.15, 0.12, 0.075, legM, { end: 'claw', bendAngle: 0.35, name: 'rightLeg' });
    lL.position.set(-0.24, 1.05, 0); lR.position.set(0.24, 1.05, 0);
    rig.body.add(lL, lR); rig.leftLeg = lL; rig.rightLeg = lR;
    const neck = K.grp('neck'); neck.position.set(0, 1.48, 0.45);
    K.add(neck, K.G.cyl(0.14, 0.22, 0.95, 8), neckM, [0, 0.45, 0.12], [0.28, 0, 0]);
    const head = K.grp('head'); head.position.set(0, 0.94, 0.26);
    K.add(head, K.G.sphere(0.26, 9, 7), neckM, [0, 0, 0]);
    // Signature broad hatchet-blade beak!
    K.add(head, K.G.box(0.12, 0.38, 0.72), beakM, [0, 0.02, 0.46]);
    const jaw = K.grp('jaw'); jaw.position.set(0, -0.14, 0.22);
    K.add(jaw, K.G.box(0.10, 0.12, 0.56), beakM, [0, -0.04, 0.26]);
    head.add(jaw);
    K.add(head, K.G.sphere(0.06, 7, 5), eyeM, [-0.18, 0.08, 0.14]);
    K.add(head, K.G.sphere(0.06, 7, 5), eyeM, [0.18, 0.08, 0.14]);
    neck.add(head); rig.body.add(neck); rig.neck = neck; rig.head = head; rig.jaw = jaw;
    // Tail feather plume
    const tail = K.makeChain(3, 0.22, 0.06, 0.25, feather, { dir: [0, 0.1, -1], name: 'tail' });
    tail.position.set(0, 1.25, -0.68); rig.body.add(tail); rig.tail = tail;
    return K.finalize(rig, "Large");
  };

  // 017: Giant Axe Beak — colossal crested snow-and-obsidian terror bird with spiked wing-spurs & huge cleaver beak
  M["Giant Axe Beak"] = (K) => {
    const rig = K.createRig("Giant Axe Beak");
    const feather = K.mat(0x28323e, { rough: 0.78 });
    const crestM = K.mat(0xc84028, { rough: 0.65 });
    const beakM = K.mat(0xd4c8a8, { rough: 0.32, metal: 0.35 });
    const legM = K.mat(0x8a6428, { rough: 0.6 });
    const eyeM = K.mat(0xff4422, { emissive: 0xff2200, emissiveIntensity: 0.95 });
    K.add(rig.body, K.G.sphere(0.75, 10, 8), feather, [0, 1.55, 0], null, [0.95, 1.0, 1.48]);
    // Stubby armored wing-flaps with spurs
    const wL = K.makeWing('feathered', 0.95, 0.55, feather, crestM, -1);
    const wR = K.makeWing('feathered', 0.95, 0.55, feather, crestM, 1);
    wL.position.set(-0.65, 1.65, 0.1); wR.position.set(0.65, 1.65, 0.1);
    rig.body.add(wL, wR); rig.leftWing = wL; rig.rightWing = wR;
    const lL = K.makeLimb(1.55, 0.18, 0.11, legM, { end: 'claw', bendAngle: 0.38, name: 'leftLeg' });
    const lR = K.makeLimb(1.55, 0.18, 0.11, legM, { end: 'claw', bendAngle: 0.38, name: 'rightLeg' });
    lL.position.set(-0.36, 1.45, 0); lR.position.set(0.36, 1.45, 0);
    rig.body.add(lL, lR); rig.leftLeg = lL; rig.rightLeg = lR;
    const neck = K.grp('neck'); neck.position.set(0, 1.98, 0.62);
    K.add(neck, K.G.cyl(0.20, 0.32, 1.15, 8), feather, [0, 0.55, 0.16], [0.25, 0, 0]);
    const head = K.grp('head'); head.position.set(0, 1.15, 0.34);
    K.add(head, K.G.sphere(0.36, 9, 7), feather, [0, 0, 0]);
    K.add(head, K.G.box(0.18, 0.58, 1.02), beakM, [0, 0.04, 0.66]);
    for (let i = 0; i < 4; i++) {
      K.add(head, K.G.cone(0.08, 0.45, 5), crestM, [0, 0.42, 0.15 - i * 0.18], [-0.5 - i * 0.15, 0, 0]);
    }
    const jaw = K.grp('jaw'); jaw.position.set(0, -0.22, 0.28);
    K.add(jaw, K.G.box(0.14, 0.18, 0.78), beakM, [0, -0.05, 0.36]);
    head.add(jaw);
    K.add(head, K.G.sphere(0.08, 7, 5), eyeM, [-0.26, 0.12, 0.22]);
    K.add(head, K.G.sphere(0.08, 7, 5), eyeM, [0.26, 0.12, 0.22]);
    neck.add(head); rig.body.add(neck); rig.neck = neck; rig.head = head; rig.jaw = jaw;
    return K.finalize(rig, "Huge");
  };

  // 018: Azer Pyromancer — brass-skinned dwarven fire elemental with blazing beard, fire mohawk & flame-maul
  M["Azer Pyromancer"] = (K) => K.buildHumanoid({
    name: "Azer Pyromancer", size: "Medium", skinColor: 0xb8742a, skinMetal: 0.78, skinRough: 0.3,
    armorColor: 0x4a2414, armorMetal: 0.65, clothColor: 0xd84414, accentColor: 0xff9922,
    eyeColor: 0xffee66, beardColor: 0xff6614, beardGlow: 0xff4400, headFlame: 0xff7718,
    rightWeapon: "maul", weaponColor: 0xff7722, weaponGlow: 0xff4400, leftWeapon: "orb", leftWeaponColor: 0xffaa22, leftWeaponGlow: 0xff5500,
    pauldrons: true, width: 1.24, heightMul: 0.78
  });

  // 019: Azer Sentinel — stocky bronze-armored fire dwarf with blazing crest, warhammer & heater shield
  M["Azer Sentinel"] = (K) => K.buildHumanoid({
    name: "Azer Sentinel", size: "Medium", skinColor: 0xc27c32, skinMetal: 0.82, skinRough: 0.28,
    armorColor: 0x7a4c22, armorMetal: 0.82, clothColor: 0x8a2810, accentColor: 0xff8818,
    eyeColor: 0xffdd44, beardColor: 0xff5510, beardGlow: 0xff3300, headFlame: 0xff6610,
    rightWeapon: "warhammer", weaponColor: 0xff8833, weaponGlow: 0xff4400, leftWeapon: "shield", leftWeaponColor: 0x8a5828,
    width: 1.26, heightMul: 0.74
  });

  // 020: Balor — colossal horned abyssal titan with blazing flame wings, lightning greatsword & fire whip
  M["Balor"] = (K) => K.buildHumanoid({
    name: "Balor", size: "Huge", skinColor: 0x8c1814, skinEmissive: 0x550c04,
    armorColor: 0x261a1a, armorMetal: 0.72, clothColor: 0x1a0c0c, accentColor: 0xff6818, eyeColor: 0xffdd33,
    horns: true, hornScale: 1.85, hornColor: 0x181010, headFlame: 0xff5510, tusks: true,
    pauldrons: true, spikedPauldrons: true, bareArms: true, armEnd: "claw", footEnd: "hoof", digitigrade: true,
    wings: "energy", wingSpan: 2.95, wingColor: 0xff5510, wingBoneColor: 0x2a1414, wingGlow: 0xff4400,
    rightWeapon: "greatsword", weaponColor: 0x77ccff, weaponGlow: 0x44aaff, weaponScale: 1.2,
    leftWeapon: "whip", leftWeaponColor: 0xff6614, leftWeaponGlow: 0xff3300,
    tail: true, tailTip: "flame", tailSpines: true, width: 1.32, heightMul: 1.18
  });

  // 021: Bandit — scruffy brigand with bandana, leather vest & curved scimitar
  M["Bandit"] = (K) => K.buildHumanoid({
    name: "Bandit", size: "Medium", helm: "bandana", helmColor: 0x78241e, skinColor: 0xc89e7c,
    armorColor: 0x5c422c, clothColor: 0x3a3228, accentColor: 0x887250, eyeColor: 0x2a1e16,
    rightWeapon: "scimitar", weaponColor: 0xb4bcc6, width: 0.96, heightMul: 0.98
  });

  // 022: Bandit Captain — swaggering brigand leader with feathered hat, cloak, scimitar & offhand dagger
  M["Bandit Captain"] = (K) => K.buildHumanoid({
    name: "Bandit Captain", size: "Medium", helm: "tricorn", helmColor: 0x2c221c, plumeColor: 0xc83024,
    skinColor: 0xc49876, armorColor: 0x6c2820, clothColor: 0x2e2420, accentColor: 0xd8a840, eyeColor: 0x221814,
    cape: true, beardColor: 0x38281c, rightWeapon: "scimitar", leftWeapon: "dagger", width: 1.04, heightMul: 1.02
  });

  // 023: Bandit Deceiver — sly arcane highwayman in hooded mantle with glowing illusion orb & dagger
  M["Bandit Deceiver"] = (K) => K.buildHumanoid({
    name: "Bandit Deceiver", size: "Medium", helm: "hood", helmColor: 0x38244a, skinColor: 0xc29e86,
    armorColor: 0x322640, clothColor: 0x4c285e, accentColor: 0xc072ff, eyeColor: 0xe298ff,
    cape: true, rightWeapon: "dagger", weaponColor: 0xc898ff, weaponGlow: 0x8833dd,
    leftWeapon: "orb", leftWeaponColor: 0xaa66ff, leftWeaponGlow: 0x7722ee, width: 0.94, heightMul: 1.0
  });

  // 024: Bandit Crime Lord — opulent fur-mantled underworld boss with ornate coat, dual curved blades & wide hat
  M["Bandit Crime Lord"] = (K) => K.buildHumanoid({
    name: "Bandit Crime Lord", size: "Medium", helm: "tricorn", helmColor: 0x4a1620, plumeColor: 0xf0c850,
    skinColor: 0xb88c6c, armorColor: 0x30141c, clothColor: 0x621826, accentColor: 0xebc048, eyeColor: 0xffcc44,
    cape: true, collar: true, pauldrons: true, rightWeapon: "scimitar", weaponColor: 0xd8dee6,
    leftWeapon: "crossbow", leftWeaponColor: 0x8a5e32, width: 1.12, heightMul: 1.06
  });

  // 025: Banshee — wailing spectral elven apparition with flowing tattered shroud & shrieking jaw
  M["Banshee"] = (K) => K.buildHumanoid({
    name: "Banshee", size: "Medium", ghostly: true, lowerBody: "ghostTail", flyHeight: 0.55,
    skinColor: 0xa6e8d8, skinEmissive: 0x38b89a, armorColor: 0x58a898, clothColor: 0x3a7870, accentColor: 0xccfff0,
    eyeColor: 0xe6ffff, ears: "pointed", hairColor: 0x88d4c8, armEnd: "claw", width: 0.88, heightMul: 1.08,
    leftArmPose: [-0.95], rightArmPose: [-0.95]
  });

  // 026: Barbed Devil — hunched crimson fiend bristling with metallic spines & razor-barbed tail
  M["Barbed Devil"] = (K) => K.buildHumanoid({
    name: "Barbed Devil", size: "Medium", skinColor: 0x982420, armorColor: 0x7a1a18, clothColor: 0x3a1010,
    accentColor: 0xd6c4a8, eyeColor: 0xffdd22, horns: true, hornScale: 0.9, bareArms: true, armEnd: "claw",
    footEnd: "claw", digitigrade: true, hunch: 0.16, tail: true, tailSpines: true, tailTip: "spikes", width: 1.05, heightMul: 1.04,
    extraFn: (rig, torso, ctx) => {
      // Iconic barbed spines all over shoulders, back & torso
      const spM = K.mat(0xd8ccb4, { rough: 0.4, metal: 0.3 });
      for (let i = 0; i < 12; i++) {
        const ang = (i / 12) * Math.PI * 2;
        const y = 0.25 + (i % 3) * 0.22;
        K.add(torso, K.G.cone(0.045, 0.34, 4), spM, [Math.cos(ang) * 0.34, y, Math.sin(ang) * 0.26], [Math.sin(ang) * 1.1, 0, -Math.cos(ang) * 1.1]);
      }
    }
  });

  // 027: Barlgura — hulking orange-furred abyssal ape-demon with massive knuckles, tusks & hunched shoulders
  M["Barlgura"] = (K) => K.buildHumanoid({
    name: "Barlgura", size: "Large", headType: "beast", hornStyle: "ears", snoutLen: 0.45,
    skinColor: 0xa84c1e, armorColor: 0x883814, clothColor: 0x4c200c, accentColor: 0xe6d4b0, eyeColor: 0xff2218,
    hunch: 0.34, bareArms: true, armEnd: "claw", armLenMul: 1.32, footEnd: "paw", width: 1.38, heightMul: 0.92,
    extraFn: (rig, torso, ctx) => {
      // Prominent ape brow & lower tusks
      K.add(rig.jaw, K.G.cone(0.06, 0.24, 5), ctx.accent, [-0.15, 0.08, 0.25]);
      K.add(rig.jaw, K.G.cone(0.06, 0.24, 5), ctx.accent, [0.15, 0.08, 0.25]);
    }
  });

  // 028: Basilisk — heavy 8-legged armored reptile with glowing emerald petrifying eyes & ridge crest
  M["Basilisk"] = (K) => K.buildQuadruped({
    name: "Basilisk", size: "Medium", skinColor: 0x4c5838, accentColor: 0x8a7846, eyeColor: 0x55ff22,
    width: 1.12, length: 1.95, legLen: 0.54, legPairs: 4, footEnd: "claw", armorPlates: true,
    snoutLen: 0.78, hornStyle: "finCrest", hornLen: 0.55, tailSegs: 6, tailSpines: true
  });

  // 029: Bearded Devil — gaunt red infernal foot-soldier with writhing serpentine beard-tendrils & saw-glaive
  M["Bearded Devil"] = (K) => K.buildHumanoid({
    name: "Bearded Devil", size: "Medium", skinColor: 0xa42822, armorColor: 0x42302c, armorMetal: 0.55,
    clothColor: 0x2c1a18, accentColor: 0xb8a48c, eyeColor: 0xffee33, ears: "pointed", horns: true, hornScale: 0.75,
    rightWeapon: "glaive", weaponColor: 0x9aa2aa, tail: true, tailTip: "spade", width: 0.98, heightMul: 1.02,
    extraFn: (rig, torso, ctx) => {
      // Signature writhing devil beard tentacles
      const bm = K.mat(0x6e1818, { rough: 0.65 });
      for (let i = -2; i <= 2; i++) {
        const t = K.makeChain(3, 0.04, 0.015, 0.16, bm, { dir: [i * 0.18, -0.85, 0.35], tip: 'stinger', tipMat: ctx.accent, name: 'beard_' + i });
        t.position.set(i * 0.05, -0.05, 0.18);
        rig.jaw.add(t);
        rig.tentacles.push(t);
      }
    }
  });

  // 030: Behir — 12-legged serpentine lightning drake with curved cobalt horns & long sinuous body
  M["Behir"] = (K) => {
    const rig = K.createRig("Behir");
    const skin = K.mat(0x284e78, { rough: 0.45, metal: 0.18 });
    const belly = K.mat(0x8cb4d8, { rough: 0.5 });
    const hornM = K.mat(0x18263a, { rough: 0.4 });
    const eyeM = K.mat(0x55ddff, { emissive: 0x33bbff, emissiveIntensity: 1.0 });
    // Long multi-segment serpentine body with 6 pairs of clawed legs
    for (let i = 0; i < 6; i++) {
      const z = 1.4 - i * 0.58;
      K.add(rig.body, K.G.sphere(0.42 - i * 0.02, 9, 7), skin, [0, 0.56, z], null, [1.05, 0.85, 1.15]);
      K.add(rig.body, K.G.box(0.48, 0.12, 0.45), belly, [0, 0.28, z]);
      for (const sx of [-1, 1]) {
        const lg = K.makeLimb(0.56, 0.09, 0.06, skin, { end: 'claw', clawMat: hornM, name: `behirLeg_${i}_${sx}` });
        lg.position.set(sx * 0.42, 0.48, z);
        rig.body.add(lg);
        if (i === 0 && sx < 0) rig.leftArm = lg;
        else if (i === 0 && sx > 0) rig.rightArm = lg;
        else rig.extraLegs.push(lg);
      }
    }
    const neck = K.grp('neck'); neck.position.set(0, 0.72, 1.65);
    K.add(neck, K.G.cyl(0.24, 0.34, 0.78, 8), skin, [0, 0.36, 0.18], [0.45, 0, 0]);
    const { head, jaw } = K.makeJawedHead({ scale: 0.78, skinMat: skin, accentMat: belly, eyeMat: eyeM, hornMat: hornM, hornStyle: 'swept', hornLen: 1.15, snoutLen: 0.9 });
    head.position.set(0, 0.72, 0.38);
    neck.add(head); rig.body.add(neck); rig.neck = neck; rig.head = head; rig.jaw = jaw;
    const tail = K.makeChain(5, 0.28, 0.05, 0.40, skin, { dir: [0, 0, -1], spines: true, spineMat: belly, name: 'tail' });
    tail.position.set(0, 0.52, -1.7); rig.body.add(tail); rig.tail = tail;
    return K.finalize(rig, "Huge");
  };

  // 031: Beholder — ICONIC veined fleshy aberration orb with proud non-clipping central eye in sculpted socket, interlocking fangs & 10 curved tapering eyestalks
  M["Beholder"] = (K) => {
    const rig = K.createRig("Beholder");
    const hide = K.mat(0x6c2856, { rough: 0.56, metal: 0.06, tex: 'hide', bumpScale: 0.055 });
    const ridge = K.mat(0x461538, { rough: 0.44, metal: 0.12, tex: 'chitin', bumpScale: 0.045 });
    const sclera = K.mat(0xf8f2e4, { rough: 0.10, metal: 0.05, tex: 'none' });
    const irisOuter = K.mat(0xcc5508, { emissive: 0x882800, emissiveIntensity: 0.55, rough: 0.14, tex: 'none' });
    const iris = K.mat(0xffbb20, { emissive: 0xff8800, emissiveIntensity: 1.05, rough: 0.10, tex: 'none' });
    const pupilM = K.mat(0x060408, { rough: 0.05, tex: 'none' });
    const catchM = K.mat(0xffffff, { emissive: 0xffffff, emissiveIntensity: 1.0, rough: 0.04, tex: 'none' });
    const gum = K.mat(0x741626, { rough: 0.24, tex: 'hide' });
    const toothM = K.mat(0xf4ecda, { rough: 0.24, tex: 'bone' });
    rig.floating = true; rig.flyHeight = 0.80;

    // Veined craggy fleshy orb (vertex-colored darker underside -> rich flushed crown)
    const orbGeo = K.paintVerts(K.sculptedSphere(0.88, 13, 10, 'craggy', 0.07), { top: 0xffffff, bot: 0x7e6478, inPlace: true });
    K.add(rig.body, orbGeo, hide, [0, 0.96, 0]);
    // Sculpted chitinous brow & dorsal crown plates (cleanly hugging upper brow — no floating equator ovals!)
    for (let i = 0; i < 4; i++) {
      const spread = (i - 1.5) * 0.48;
      K.add(rig.body, K.G.domedShell(0.24), ridge, [Math.sin(spread) * 0.66, 1.48 - Math.abs(spread) * 0.12, Math.cos(spread) * 0.42 + 0.16], [0.22, spread, 0], [0.95, 0.55, 0.90]);
    }
    // Protruding fleshy orbital socket rim & heavy angry eyelids anchored on rig.body (NEVER clips during head sway!)
    K.add(rig.body, K.G.torus(0.39, 0.105, 7, 16), ridge, [0, 1.06, 0.80]);
    K.add(rig.body, K.G.torus(0.42, 0.09, 6, 14, Math.PI), hide, [0, 1.12, 0.86], [0.35, 0, 0]);
    K.add(rig.body, K.G.torus(0.41, 0.07, 6, 14, Math.PI), hide, [0, 1.00, 0.84], [-0.28, 0, Math.PI]);
    // Deep recessed socket interior backing
    K.add(rig.body, K.G.sphere(0.38, 9, 7), gum, [0, 1.06, 0.72]);

    // Central Eyeball (rig.head) seated PROUD at z=0.84 — sphere rotates smoothly inside its anchored socket with ZERO clipping!
    const head = K.grp('head'); head.position.set(0, 1.06, 0.84);
    K.add(head, K.G.sphere(0.35, 11, 9), sclera, [0, 0, 0]);
    K.add(head, K.G.sphere(0.25, 10, 7), irisOuter, [0, 0, 0.14]);
    K.add(head, K.G.sphere(0.20, 9, 7), iris, [0, 0, 0.20]);
    K.add(head, K.G.sphere(0.13, 7, 5), pupilM, [0, 0, 0.30], null, [0.34, 1.25, 0.45]);
    K.add(head, K.G.sphere(0.055, 6, 4), catchM, [0.10, 0.11, 0.34]);
    rig.body.add(head); rig.head = head;

    // Wide grinning maw with dark gums & shared properly oriented INTERLOCKING fangs!
    K.add(rig.body, K.G.sphere(0.44, 10, 7), gum, [0, 0.56, 0.62], null, [1.22, 0.42, 0.56]);
    const jaw = K.grp('jaw'); jaw.position.set(0, 0.50, 0.58);
    K.add(jaw, K.G.torus(0.38, 0.095, 6, 13, Math.PI), ridge, [0, -0.06, 0.12], [Math.PI / 2, 0, Math.PI]);
    K.addToothRow(rig.body, {
      upper: true, mode: 'arch', count: 7, width: 0.72, zFront: 0.88, zCurve: 0.14,
      gumY: 0.64, yCurve: 0.04, len: 0.21, radius: 0.046, toothMat: toothM
    });
    K.addToothRow(jaw, {
      upper: false, mode: 'arch', count: 6, interlock: true, width: 0.68, zFront: 0.30, zCurve: 0.12,
      gumY: 0.02, yCurve: 0.03, len: 0.19, radius: 0.042, toothMat: toothM
    });
    rig.body.add(jaw); rig.jaw = jaw;

    // 10 organically curved & tapered fleshy eyestalks (TaperTube along S-curves, zero rotation clobber!)
    const eyeColors = [0xff3344, 0x33ddff, 0x77ff33, 0xffcc22, 0xdd44ff, 0xff6622, 0x44ffaa, 0xaa66ff, 0xff44aa, 0x66aaff];
    for (let i = 0; i < 10; i++) {
      const ang = (i / 10) * Math.PI * 2 + 0.15;
      const ca = Math.cos(ang), sa = Math.sin(ang);
      const len = 0.82 + (i % 2) * 0.22;
      const es = K.grp('eyestalk_' + i);
      es.position.set(ca * 0.52, 1.52 + (i % 2) * 0.10, sa * 0.44);
      const pts = [
        [0, -0.06, 0],
        [ca * 0.24 * len, 0.44 * len, sa * 0.22 * len],
        [ca * 0.62 * len, 0.78 * len, sa * 0.50 * len],
        [ca * 0.74 * len, 0.68 * len, sa * 0.66 * len + 0.14]
      ];
      K.add(es, K.taperTube(pts, 0.088, 0.042, 6, 8, { rings: 4, ringAmp: 0.08 }), hide);
      const tip = pts[3];
      const eMat = K.mat(eyeColors[i], { emissive: eyeColors[i], emissiveIntensity: 1.05, rough: 0.12, tex: 'none' });
      K.addDetailedEye(es, 0.095, eMat, tip, { scleraMat: sclera, noSocket: true, slit: true, lean: true });
      rig.body.add(es); rig.eyestalks.push(es);
    }
    return K.finalize(rig, "Large");
  };

  // 032: Berserker Commander — towering fur-cloaked warlord with horned helm, twin battleaxes & spiked pauldrons
  M["Berserker Commander"] = (K) => K.buildHumanoid({
    name: "Berserker Commander", size: "Medium", helm: "horned", helmColor: 0x565c64, hornColor: 0xe6dac0,
    skinColor: 0xc29274, armorColor: 0x483226, clothColor: 0x6e2018, accentColor: 0xc8a44a, eyeColor: 0xffaa22,
    beardColor: 0x5c341a, cape: true, pauldrons: true, spikedPauldrons: true, bareArms: true,
    rightWeapon: "greataxe", leftWeapon: "axe", width: 1.24, heightMul: 1.12
  });

  // 033: Berserker — wild bare-chested warrior with shaggy hair, war-paint belt & heavy greataxe
  M["Berserker"] = (K) => K.buildHumanoid({
    name: "Berserker", size: "Medium", skinColor: 0xc89a7a, armorColor: 0xc29070, clothColor: 0x5c3c24,
    accentColor: 0x8a2820, eyeColor: 0x382018, hairColor: 0x5c381e, beardColor: 0x5c381e, bareArms: true,
    rightWeapon: "greataxe", weaponColor: 0x9aa2ac, width: 1.16, heightMul: 1.04
  });

  // 034-037: BLACK DRAGONS (Forward-curving skull horns, hollowed sunken eyes, acid-etched fins — distinct per age!)
  M["Black Dragon Wyrmling"] = (K) => K.buildDragon({
    name: "Black Dragon Wyrmling", size: "Medium", age: "wyrmling",
    color: 0x1e2024, bellyColor: 0x383e3a, accentColor: 0x587a34, hornColor: 0x141416, wingColor: 0x2a302c, eyeColor: 0x88ff22,
    hornStyle: "forward", hornLen: 0.72, snoutLen: 0.85, spineCount: 4, tailTip: "fin"
  });
  M["Young Black Dragon"] = (K) => K.buildDragon({
    name: "Young Black Dragon", size: "Large", age: "young",
    color: 0x1a1c20, bellyColor: 0x343c36, accentColor: 0x5e8830, hornColor: 0x101214, wingColor: 0x262e2a, eyeColor: 0x99ff22,
    hornStyle: "forward", hornLen: 0.88, snoutLen: 0.92, spineCount: 5, neckMul: 1.12, tailTip: "fin"
  });
  M["Adult Black Dragon"] = (K) => K.buildDragon({
    name: "Adult Black Dragon", size: "Huge", age: "adult",
    color: 0x16181c, bellyColor: 0x2e3832, accentColor: 0x62962e, hornColor: 0x0c0e10, wingColor: 0x222a26, eyeColor: 0xaaff22,
    hornStyle: "forward", hornLen: 1.08, snoutLen: 0.96, spineCount: 7, spineHeight: 1.35, neckMul: 1.18, tailTip: "fin"
  });
  M["Ancient Black Dragon"] = (K) => K.buildDragon({
    name: "Ancient Black Dragon", size: "Gargantuan", age: "ancient",
    color: 0x121418, bellyColor: 0x28342c, accentColor: 0x70b428, hornColor: 0x0a0a0c, wingColor: 0x1c2420, eyeColor: 0xbbff22,
    hornStyle: "forward", hornLen: 1.28, snoutLen: 1.02, spineCount: 9, spineHeight: 1.55, neckMul: 1.24, chinSpikes: true, tailTip: "spikes"
  });

  // 038: Black Pudding — sculpted undulating corrosive tar-ooze with blister domes, oil-sheen ripples & 3 lashing curved pseudopods!
  M["Black Pudding"] = (K) => {
    const rig = K.createRig("Black Pudding");
    const ooze = K.mat(0x14151c, { rough: 0.22, metal: 0.34, tex: 'hide', bumpScale: 0.030, emissive: 0x0c1410, emissiveIntensity: 0.28 });
    const sheen = K.mat(0x28323c, { rough: 0.10, metal: 0.52, tex: 'none' });
    const acidM = K.mat(0x3a6428, { rough: 0.16, emissive: 0x244814, emissiveIntensity: 0.45, tex: 'none' });
    // Sculpted irregular rippling tar mound (not a plain flat sphere!)
    const moundGeo = K.paintVerts(K.lathe([
      [1.12, 0.0], [1.06, 0.18], [0.92, 0.42], [0.76, 0.72], [0.46, 0.96], [0.01, 1.06]
    ], 12, { pleats: 6, pleatAmp: 0.14 }), { top: 0xffffff, bot: 0x585c68, inPlace: true });
    K.add(rig.body, moundGeo, ooze, [0, 0, 0]);
    K.add(rig.body, K.sculptedSphere(0.56, 10, 7, 'craggy', 0.14), ooze, [0.22, 0.62, 0.14], null, [1.0, 0.78, 0.92]);
    // Caustic tar blisters & bubbling acid pockets
    for (let i = 0; i < 7; i++) {
      const ang = (i / 7) * Math.PI * 2;
      const r = 0.44 + (i % 3) * 0.22;
      K.add(rig.body, K.G.sphere(0.11 + (i % 3) * 0.05, 7, 5), i % 3 === 0 ? acidM : sheen, [Math.cos(ang) * r, 0.28 + (i % 2) * 0.34, Math.sin(ang) * r]);
    }
    // 3 sinuous rising curved pseudopods (fixed outward normals!)
    const podSpecs = [
      [-0.58, 0.48, 0.38, [[0, 0, 0], [-0.34, 0.46, 0.22], [-0.52, 0.92, 0.56], [-0.28, 1.18, 0.76]]],
      [0.56, 0.52, 0.36,  [[0, 0, 0], [0.36, 0.52, 0.24], [0.48, 1.04, 0.52], [0.22, 1.28, 0.72]]],
      [0.02, 0.82, -0.18, [[0, 0, 0], [0.14, 0.46, 0.14], [-0.12, 0.88, 0.36], [0.06, 1.08, 0.62]]]
    ];
    podSpecs.forEach(([px, py, pz, pts], idx) => {
      const p = K.makeCurvedTentacle(pts, 0.20, 0.065, idx === 2 ? sheen : ooze, { rings: 3, name: 'pseudopod_' + idx });
      p.position.set(px, py, pz);
      rig.body.add(p); rig.tentacles.push(p);
    });
    return K.finalize(rig, "Large");
  };

  // 039: Twig Blight — spindly dead-wood spriggan made of jagged dry twigs
  M["Twig Blight"] = (K) => K.buildHumanoid({
    name: "Twig Blight", size: "Small", skinColor: 0x4e3b28, armorColor: 0x423120, clothColor: 0x382818,
    accentColor: 0x6a5034, eyeColor: 0xaa3018, skeletal: true, armEnd: "claw", footEnd: "claw",
    hunch: 0.22, width: 0.65, heightMul: 0.88,
    extraFn: (rig, torso, ctx) => {
      for (let i = 0; i < 6; i++) {
        K.add(torso, K.G.cone(0.03, 0.45, 4), ctx.skin, [(i - 2.5) * 0.11, 0.55, -0.14], [-0.4, 0, (i - 2.5) * 0.25]);
      }
    }
  });

  // 040: Needle Blight — tall thorny conifer-husk humanoid bristling with sharp pine-quill spikes
  M["Needle Blight"] = (K) => K.buildHumanoid({
    name: "Needle Blight", size: "Medium", skinColor: 0x464e32, armorColor: 0x3a4228, clothColor: 0x2e3520,
    accentColor: 0x7a8a44, eyeColor: 0xd85522, armEnd: "claw", footEnd: "claw", hunch: 0.18, width: 0.88, heightMul: 1.05,
    extraFn: (rig, torso, ctx) => {
      for (let i = 0; i < 14; i++) {
        const ang = (i / 14) * Math.PI * 2;
        K.add(torso, K.G.cone(0.025, 0.42, 4), ctx.accent, [Math.cos(ang) * 0.30, 0.35 + (i % 3) * 0.18, Math.sin(ang) * 0.24], [Math.sin(ang) * 1.2, 0, -Math.cos(ang) * 1.2]);
      }
    }
  });

  // 041: Vine Blight — tangled creeping mass of knotted dark vines with lashing tendril arms
  M["Vine Blight"] = (K) => K.buildHumanoid({
    name: "Vine Blight", size: "Medium", skinColor: 0x2d4824, armorColor: 0x22381c, clothColor: 0x3b5c2c,
    accentColor: 0x527a34, eyeColor: 0xddcc22, armEnd: "claw", lowerBody: "robe", width: 1.12, heightMul: 0.96,
    extraFn: (rig, torso, ctx) => {
      for (let i = 0; i < 4; i++) {
        const sx = i < 2 ? -1 : 1;
        const v = K.makeChain(5, 0.06, 0.02, 0.24, ctx.cloth, { dir: [sx * 0.6, 0.1, 0.6], name: 'vine_' + i });
        v.position.set(sx * 0.32, 0.45 + (i % 2) * 0.25, 0.12);
        torso.add(v); rig.tentacles.push(v);
      }
    }
  });

  // 042: Tree Blight — sculpted twisted deadwood horror with curved gnarling roots, antlered dead branches & glowing sap maw
  M["Tree Blight"] = (K) => {
    const rig = K.createRig("Tree Blight");
    const bark = K.mat(0x34241a, { rough: 0.90 });
    const rot = K.mat(0x6e1410, { emissive: 0x550808, emissiveIntensity: 0.7 });
    const branchM = K.mat(0x261a12, { rough: 0.92 });
    const trunk = K.lathe([[0.78, 0], [0.58, 0.65], [0.46, 1.45], [0.54, 2.15], [0.42, 2.75]], 14, { pleats: 7, pleatAmp: 0.11 });
    K.add(rig.body, trunk, bark);
    const head = K.grp('head'); head.position.set(0, 1.65, 0.46);
    K.add(head, K.G.sphere(0.32, 10, 8), rot, [0, 0, 0], null, [1.3, 0.85, 0.5]);
    K.addDetailedEye(head, 0.095, K.mat(0xff3818, { emissive: 0xff2200, emissiveIntensity: 1.2 }), [-0.20, 0.34, 0.06], { noPupil: true });
    K.addDetailedEye(head, 0.095, K.mat(0xff3818, { emissive: 0xff2200, emissiveIntensity: 1.2 }), [0.20, 0.34, 0.06], { noPupil: true });
    const jaw = K.grp('jaw'); jaw.position.set(0, -0.20, 0.04);
    K.add(jaw, K.G.craggyRock(0.28), bark, [0, -0.06, 0.08], null, [1.5, 0.45, 0.8]);
    head.add(jaw); rig.body.add(head); rig.head = head; rig.jaw = jaw;
    // Gnarled curved skeletal deadwood crown branches (taperTube!)
    for (let i = 0; i < 8; i++) {
      const ang = (i / 8) * Math.PI * 2;
      const br = K.taperTube([
        [Math.cos(ang) * 0.32, 2.48, Math.sin(ang) * 0.32],
        [Math.cos(ang) * 0.72, 3.15, Math.sin(ang) * 0.72],
        [Math.cos(ang + 0.35) * 1.15, 3.85 + (i % 2) * 0.45, Math.sin(ang + 0.35) * 1.15]
      ], 0.12, 0.018, 7, 10);
      K.add(rig.body, br, branchM);
    }
    const aL = K.makeChain(4, 0.18, 0.045, 0.44, bark, { dir: [-0.82, 0.12, 0.45], tip: 'spikes', tipMat: branchM, name: 'leftArm' });
    const aR = K.makeChain(4, 0.18, 0.045, 0.44, bark, { dir: [0.82, 0.12, 0.45], tip: 'spikes', tipMat: branchM, name: 'rightArm' });
    aL.position.set(-0.55, 2.05, 0.1); aR.position.set(0.55, 2.05, 0.1);
    rig.body.add(aL, aR); rig.leftArm = aL; rig.rightArm = aR;
    for (let i = 0; i < 5; i++) {
      const ang = (i / 5) * Math.PI * 2 + 0.4;
      const rt = K.makeLimb(1.05, 0.20, 0.09, bark, { end: 'claw', name: 'root_' + i });
      rt.position.set(Math.cos(ang) * 0.50, 0.92, Math.sin(ang) * 0.50);
      rig.body.add(rt); rig.extraLegs.push(rt);
    }
    return K.finalize(rig, "Huge");
  };

  // 043: Gulthias Blight — titanic vampire-blood tree abomination with glowing crimson heartwood core & thrashing roots
  M["Gulthias Blight"] = (K) => {
    const rig = K.createRig("Gulthias Blight");
    const bark = K.mat(0x221418, { rough: 0.92 });
    const heart = K.mat(0xcc1428, { emissive: 0xaa0818, emissiveIntensity: 1.1, rough: 0.25 });
    const thorn = K.mat(0x4a1a22, { rough: 0.75 });
    K.add(rig.body, K.G.cyl(0.68, 1.05, 3.2, 9), bark, [0, 1.8, 0]);
    // Glowing exposed blood-heart inside split rib-bark
    K.add(rig.body, K.G.ico(0.52, 1), heart, [0, 1.85, 0.35]);
    const head = K.grp('head'); head.position.set(0, 2.65, 0.55);
    K.add(head, K.G.sphere(0.12, 7, 6), heart, [-0.26, 0.15, 0.1]);
    K.add(head, K.G.sphere(0.12, 7, 6), heart, [0.26, 0.15, 0.1]);
    const jaw = K.grp('jaw'); jaw.position.set(0, -0.22, 0.05);
    K.add(jaw, K.G.box(0.65, 0.22, 0.35), bark, [0, -0.08, 0.1]);
    head.add(jaw); rig.body.add(head); rig.head = head; rig.jaw = jaw;
    // Crown of thorny vampire spires + 4 writhing blood-roots
    for (let i = 0; i < 10; i++) {
      const ang = (i / 10) * Math.PI * 2;
      K.add(rig.body, K.G.cone(0.14, 1.9, 5), i % 2 === 0 ? bark : thorn, [Math.cos(ang) * 0.65, 3.65, Math.sin(ang) * 0.65], [Math.sin(ang) * 0.55, 0, -Math.cos(ang) * 0.55]);
    }
    for (let i = 0; i < 4; i++) {
      const ang = (i / 4) * Math.PI * 2 + 0.5;
      const tn = K.makeChain(5, 0.22, 0.06, 0.52, bark, { dir: [Math.cos(ang) * 0.85, 0.15, Math.sin(ang) * 0.85], spines: true, spineMat: heart, name: 'gRoot_' + i });
      tn.position.set(Math.cos(ang) * 0.68, 1.35, Math.sin(ang) * 0.68);
      rig.body.add(tn); rig.tentacles.push(tn);
    }
    return K.finalize(rig, "Gargantuan");
  };

  // 044: Blink Dog — lean silver-gold fey hound with glowing phase-shimmer mane & pointed ears
  M["Blink Dog"] = (K) => K.buildQuadruped({
    name: "Blink Dog", size: "Medium", skinColor: 0xc8a468, accentColor: 0x8ce8ff, eyeColor: 0x66e8ff,
    width: 0.72, length: 1.45, legLen: 0.82, footEnd: "paw", hornStyle: "ears", snoutLen: 0.85, tailSegs: 5, tailUp: true,
    extraFn: (rig) => {
      K.add(rig.body, K.G.torus(0.68, 0.025, 6, 20), K.mat(0x88eeff, { emissive: 0x44ccff, emissiveIntensity: 0.9, transparent: true, opacity: 0.7 }), [0, 1.0, 0], [Math.PI / 2, 0, 0]);
    }
  });

  // 045: Blob of Annihilation — titanic cosmic dark-matter ooze titan with swirling void core & floating debris rings
  M["Blob of Annihilation"] = (K) => {
    const rig = K.createRig("Blob of Annihilation");
    const voidM = K.mat(0x160a24, { rough: 0.15, metal: 0.4, emissive: 0x3b1266, emissiveIntensity: 0.5 });
    const glowM = K.mat(0xcc44ff, { emissive: 0xbb22ff, emissiveIntensity: 1.1, transparent: true, opacity: 0.78 });
    const boneM = K.mat(0xd8ceb8, { rough: 0.6 });
    K.add(rig.body, K.G.ico(1.65, 2), voidM, [0, 1.45, 0], null, [1.22, 0.92, 1.18]);
    K.add(rig.body, K.G.torus(2.05, 0.08, 7, 24), glowM, [0, 1.45, 0], [0.45, 0.2, 0.3]);
    K.add(rig.body, K.G.torus(1.85, 0.06, 7, 24), glowM, [0, 1.55, 0], [-0.55, 0.5, -0.2]);
    // Embedded drifting skulls & colossal pseudopods
    for (let i = 0; i < 6; i++) {
      const ang = (i / 6) * Math.PI * 2;
      K.add(rig.body, K.G.sphere(0.24, 8, 6), boneM, [Math.cos(ang) * 1.35, 1.15 + (i % 3) * 0.42, Math.sin(ang) * 1.35]);
      const p = K.makeChain(5, 0.32, 0.08, 0.48, voidM, { dir: [Math.cos(ang) * 0.75, 0.45, Math.sin(ang) * 0.75], tip: 'club', tipMat: glowM, name: 'annihTent_' + i });
      p.position.set(Math.cos(ang) * 1.1, 1.1, Math.sin(ang) * 1.1);
      rig.body.add(p); rig.tentacles.push(p);
    }
    return K.finalize(rig, "Gargantuan");
  };

  // 046-049: BLUE DRAGONS (Iconic giant nasal horn, wide frilled ears, heavy desert cobalt build — distinct per age!)
  M["Blue Dragon Wyrmling"] = (K) => K.buildDragon({
    name: "Blue Dragon Wyrmling", size: "Medium", age: "wyrmling",
    color: 0x2052a8, bellyColor: 0x90b4dc, accentColor: 0x62c4ff, hornColor: 0xd8cdb4, wingColor: 0x2e64b8, eyeColor: 0x66e8ff,
    hornStyle: "nasal", hornLen: 0.78, snoutLen: 0.80, spineCount: 4
  });
  M["Young Blue Dragon"] = (K) => K.buildDragon({
    name: "Young Blue Dragon", size: "Large", age: "young",
    color: 0x1a489e, bellyColor: 0x86acd6, accentColor: 0x55b8ff, hornColor: 0xd2c6ac, wingColor: 0x2658ae, eyeColor: 0x55ddff,
    hornStyle: "nasal", hornLen: 0.96, snoutLen: 0.86, spineCount: 6, widthMul: 1.06
  });
  M["Adult Blue Dragon"] = (K) => K.buildDragon({
    name: "Adult Blue Dragon", size: "Huge", age: "adult",
    color: 0x143e92, bellyColor: 0x7ca2cc, accentColor: 0x48b0ff, hornColor: 0xcabca0, wingColor: 0x1e4ea2, eyeColor: 0x44d4ff,
    hornStyle: "nasal", hornLen: 1.18, snoutLen: 0.92, spineCount: 7, widthMul: 1.14, tailTip: "spade"
  });
  M["Ancient Blue Dragon"] = (K) => K.buildDragon({
    name: "Ancient Blue Dragon", size: "Gargantuan", age: "ancient",
    color: 0x0e3484, bellyColor: 0x7098c4, accentColor: 0x66ccff, hornColor: 0xe0d6c2, wingColor: 0x164292, eyeColor: 0x88eeff,
    hornStyle: "nasal", hornLen: 1.42, snoutLen: 0.98, spineCount: 9, widthMul: 1.22, chinSpikes: true, tailTip: "club"
  });

  // 050: Bone Devil — tall gaunt skeletal-insectoid devil with scorpion stinger tail & barbed hook polearm
  M["Bone Devil"] = (K) => K.buildHumanoid({
    name: "Bone Devil", size: "Large", skull: true, skinColor: 0xcbc2a8, armorColor: 0xb6ac92, clothColor: 0x4a221c,
    accentColor: 0x8a1c18, eyeColor: 0xff3318, skeletal: true, armEnd: "claw", footEnd: "claw", digitigrade: true,
    rightWeapon: "harpoon", weaponColor: 0x6c727a, tail: true, tailSegs: 7, tailTip: "stinger", tailSpines: true,
    width: 0.88, heightMul: 1.24
  });

  // 051: Bone Naga — skeletal undead great serpent with ribcage coils & glowing necromantic skull
  M["Bone Naga"] = (K) => {
    const rig = K.createRig("Bone Naga");
    const bone = K.mat(0xd8ceb4, { rough: 0.65 });
    const glow = K.mat(0x55ff66, { emissive: 0x33dd44, emissiveIntensity: 1.0 });
    // Coiled spine & rib rings
    for (let i = 0; i < 8; i++) {
      const ang = i * 0.65;
      const r = 0.72 - i * 0.05;
      K.add(rig.body, K.G.torus(0.22 - i * 0.012, 0.045, 6, 12), bone, [Math.cos(ang) * r, 0.25 + i * 0.14, Math.sin(ang) * r], [Math.PI / 2, ang, 0]);
    }
    const neck = K.grp('neck'); neck.position.set(0, 1.2, 0.25);
    K.add(neck, K.G.cyl(0.08, 0.12, 0.95, 7), bone, [0, 0.45, 0.15], [0.22, 0, 0]);
    for (let r = 0; r < 5; r++) {
      K.add(neck, K.G.torus(0.18 - r * 0.015, 0.025, 5, 10), bone, [0, 0.12 + r * 0.16, 0.08 + r * 0.02], [Math.PI / 2, 0, 0]);
    }
    const { head, jaw } = K.makeJawedHead({ scale: 0.72, skinMat: bone, accentMat: bone, eyeMat: glow, snoutLen: 0.68, hornStyle: 'none' });
    head.position.set(0, 0.98, 0.26);
    neck.add(head); rig.body.add(neck); rig.neck = neck; rig.head = head; rig.jaw = jaw;
    const tail = K.makeChain(5, 0.15, 0.04, 0.34, bone, { dir: [0, 0, -1], rings: true, name: 'tail' });
    tail.position.set(0, 0.22, -0.55); rig.body.add(tail); rig.tail = tail;
    return K.finalize(rig, "Large");
  };

  // 052-055: BRASS DRAGONS (Metallic burnished brass, iconic wide wing-like head plates, desert sleek build)
  M["Brass Dragon Wyrmling"] = (K) => K.buildDragon({
    name: "Brass Dragon Wyrmling", size: "Medium", age: "wyrmling", metallic: true,
    color: 0xc29242, bellyColor: 0xe6c87c, accentColor: 0xdca84a, hornColor: 0x8a5e22, wingColor: 0xd4a652, eyeColor: 0xffaa22,
    hornStyle: "brassPlates", hornLen: 0.75, snoutLen: 0.84, spineCount: 4
  });
  M["Young Brass Dragon"] = (K) => K.buildDragon({
    name: "Young Brass Dragon", size: "Large", age: "young", metallic: true,
    color: 0xb88636, bellyColor: 0xe0be6e, accentColor: 0xd69e3e, hornColor: 0x7c501a, wingColor: 0xca9a46, eyeColor: 0xffb828,
    hornStyle: "brassPlates", hornLen: 0.94, snoutLen: 0.90, spineCount: 5, neckMul: 1.10
  });
  M["Adult Brass Dragon"] = (K) => K.buildDragon({
    name: "Adult Brass Dragon", size: "Huge", age: "adult", metallic: true,
    color: 0xae7c2c, bellyColor: 0xdab462, accentColor: 0xd09432, hornColor: 0x6e4414, wingColor: 0xc0903a, eyeColor: 0xffc433,
    hornStyle: "brassPlates", hornLen: 1.15, snoutLen: 0.95, spineCount: 7, neckMul: 1.15, chinSpikes: true
  });
  M["Ancient Brass Dragon"] = (K) => K.buildDragon({
    name: "Ancient Brass Dragon", size: "Gargantuan", age: "ancient", metallic: true,
    color: 0xa47024, bellyColor: 0xd4aa54, accentColor: 0xe8b448, hornColor: 0x5c360e, wingColor: 0xb88430, eyeColor: 0xffdd55,
    hornStyle: "brassPlates", hornLen: 1.38, snoutLen: 1.0, spineCount: 9, neckMul: 1.22, chinSpikes: true, tailTip: "spade"
  });

  // 056-059: BRONZE DRAGONS (Metallic verdigris-bronze, swept fluted sea-frills, aquatic tail fin!)
  M["Bronze Dragon Wyrmling"] = (K) => K.buildDragon({
    name: "Bronze Dragon Wyrmling", size: "Medium", age: "wyrmling", metallic: true,
    color: 0x9c6e38, bellyColor: 0xc8a468, accentColor: 0x4c8c7c, hornColor: 0x583c1c, wingColor: 0x8a643a, eyeColor: 0x55eecc,
    hornStyle: "bronzeFrill", hornLen: 0.72, tailTip: "fin", spineCount: 4
  });
  M["Young Bronze Dragon"] = (K) => K.buildDragon({
    name: "Young Bronze Dragon", size: "Large", age: "young", metallic: true,
    color: 0x906430, bellyColor: 0xc0985c, accentColor: 0x448878, hornColor: 0x4e3416, wingColor: 0x7e5a32, eyeColor: 0x44e8c4,
    hornStyle: "bronzeFrill", hornLen: 0.90, tailTip: "fin", spineCount: 6, widthMul: 1.06
  });
  M["Adult Bronze Dragon"] = (K) => K.buildDragon({
    name: "Adult Bronze Dragon", size: "Huge", age: "adult", metallic: true,
    color: 0x865a28, bellyColor: 0xb88e52, accentColor: 0x3c8474, hornColor: 0x442c12, wingColor: 0x74522a, eyeColor: 0x33e0bc,
    hornStyle: "bronzeFrill", hornLen: 1.12, tailTip: "fin", spineCount: 7, widthMul: 1.12
  });
  M["Ancient Bronze Dragon"] = (K) => K.buildDragon({
    name: "Ancient Bronze Dragon", size: "Gargantuan", age: "ancient", metallic: true,
    color: 0x7c5020, bellyColor: 0xb08448, accentColor: 0x348272, hornColor: 0x3a240e, wingColor: 0x6a4822, eyeColor: 0x66ffee,
    hornStyle: "bronzeFrill", hornLen: 1.35, tailTip: "fin", spineCount: 9, widthMul: 1.20, chinSpikes: true
  });

  // 060: Bugbear Stalker — hulking long-armed hairy ambush predator in hooded stealth cloak with morningstar
  M["Bugbear Stalker"] = (K) => K.buildHumanoid({
    name: "Bugbear Stalker", size: "Medium", helm: "hood", helmColor: 0x383226,
    skinColor: 0x8a643c, armorColor: 0x4c3c28, clothColor: 0x342c20, accentColor: 0x786246, eyeColor: 0xffaa22,
    ears: "pointed", tusks: true, cape: true, armLenMul: 1.28, hunch: 0.16,
    rightWeapon: "morningstar", leftWeapon: "spear", width: 1.22, heightMul: 1.14
  });

  // 061: Bugbear Warrior — burly ochre-furred goblinoid brute with spiked pauldron, warhammer & round shield
  M["Bugbear Warrior"] = (K) => K.buildHumanoid({
    name: "Bugbear Warrior", size: "Medium", skinColor: 0x9c7242, armorColor: 0x5c3e26, clothColor: 0x6a281c,
    accentColor: 0x9a8c78, eyeColor: 0xff8818, ears: "pointed", tusks: true, hairColor: 0x4e3620,
    pauldrons: true, armLenMul: 1.24, rightWeapon: "warhammer", leftWeapon: "shield", width: 1.20, heightMul: 1.10
  });

  // 062: Bulette — ICONIC armored landshark with overlapping steel-gray dorsal plates, shark dorsal fin & gaping jaws
  M["Bulette"] = (K) => K.buildQuadruped({
    name: "Bulette", size: "Large", skinColor: 0x5c6268, accentColor: 0x3e444a, eyeColor: 0xffaa22,
    rough: 0.45, metal: 0.35, width: 1.38, length: 1.85, legLen: 0.65, footEnd: "claw",
    armorPlates: true, dorsalFin: true, hornStyle: "none", snoutLen: 0.88, headScale: 0.95, tailSegs: 4, tailTip: "fin"
  });

  // 063: Bulette Pup — stocky compact juvenile landshark with stubby dorsal plate & oversized chomping snout
  M["Bulette Pup"] = (K) => K.buildQuadruped({
    name: "Bulette Pup", size: "Medium", skinColor: 0x6e7678, accentColor: 0x4c5458, eyeColor: 0xffcc44,
    rough: 0.5, metal: 0.25, width: 1.25, length: 1.32, legLen: 0.48, footEnd: "claw",
    dorsalFin: true, hornStyle: "none", snoutLen: 0.72, headScale: 1.14, tailSegs: 3
  });

  // 064: Bullywug Bog Sage — frog-headed swamp shaman with inflated throat sac, lily-cap mantle & glowing acid staff
  M["Bullywug Bog Sage"] = (K) => K.buildHumanoid({
    name: "Bullywug Bog Sage", size: "Medium", skinColor: 0x4e7844, armorColor: 0x365430, clothColor: 0x526e32,
    accentColor: 0x98e838, eyeColor: 0xffee22, lowerBody: "robe", bellyBulge: true,
    rightWeapon: "staff", weaponColor: 0x77ff22, weaponGlow: 0x55dd11, width: 1.10, heightMul: 0.88,
    extraFn: (rig, torso, ctx) => {
      // Frog bulging eyes on top of head + swamp reed crown
      K.add(rig.head, K.G.sphere(0.11, 8, 6), ctx.skin, [-0.17, 0.32, 0.14]);
      K.add(rig.head, K.G.sphere(0.11, 8, 6), ctx.skin, [0.17, 0.32, 0.14]);
      K.add(rig.head, K.G.sphere(0.06, 7, 5), ctx.eyeM, [-0.17, 0.34, 0.23]);
      K.add(rig.head, K.G.sphere(0.06, 7, 5), ctx.eyeM, [0.17, 0.34, 0.23]);
    }
  });

  // 065: Bullywug Warrior — amphibious frog-folk scout with webbed feet, wide toad head, leather harness & spear
  M["Bullywug Warrior"] = (K) => K.buildHumanoid({
    name: "Bullywug Warrior", size: "Medium", skinColor: 0x5c844a, armorColor: 0x5c462e, clothColor: 0x3e522c,
    accentColor: 0x8a7248, eyeColor: 0xffcc18, digitigrade: true, footEnd: "claw", bellyBulge: true,
    rightWeapon: "rapier", leftWeapon: "shield", leftWeaponColor: 0x5c462c, width: 1.06, heightMul: 0.82,
    extraFn: (rig, torso, ctx) => {
      K.add(rig.head, K.G.sphere(0.10, 8, 6), ctx.skin, [-0.16, 0.30, 0.12]);
      K.add(rig.head, K.G.sphere(0.10, 8, 6), ctx.skin, [0.16, 0.30, 0.12]);
      K.add(rig.head, K.G.sphere(0.055, 7, 5), ctx.eyeM, [-0.16, 0.32, 0.21]);
      K.add(rig.head, K.G.sphere(0.055, 7, 5), ctx.eyeM, [0.16, 0.32, 0.21]);
    }
  });

})(window);
