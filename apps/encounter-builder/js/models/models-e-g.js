/* ============================================================================
   Procedural 3D Monster Models: E – G (69 Monsters, #115–#183)
   Every monster has its own individually specified silhouette & anatomy.
   ============================================================================ */
(function (global) {
  'use strict';
  const M = global.MONSTER_MODELS = global.MONSTER_MODELS || {};

  // 115: Earth Elemental — heavy craggy granite monolith colossus with swinging boulder arms/shoulders, rooted stone legs & pulsing molten-amber fissure seams!
  M["Earth Elemental"] = (K) => {
    const rig = K.createRig("Earth Elemental");
    const rock = K.mat(0x6c6052, { rough: 0.94, metal: 0.06, tex: 'stone', flat: true });
    const slate = K.mat(0x464038, { rough: 0.92, tex: 'stone', flat: true });
    const vein = K.mat(0xff9a1e, { emissive: 0xee6608, emissiveIntensity: 1.05, flat: true, tex: 'none' });
    // Heavy monolithic chest & waist boulders with prominent glowing cracked magma-crystal fissure seams!
    K.add(rig.body, K.G.craggyRock(0.96), rock, [0, 1.48, 0], [0.18, 0.35, 0], [1.22, 1.12, 0.86]);
    K.add(rig.body, K.G.craggyRock(0.68), slate, [0, 0.88, -0.04], [0, 0.5, 0], [1.14, 0.72, 0.84]);
    // Prominent jagged glowing lava-fissure seams hugging the front chest, waist & back contour!
    const chestCracks = [
      [[-0.08, 1.98, 0.78], [0.12, 1.62, 0.90], [-0.06, 1.24, 0.84], [0.08, 0.86, 0.72]],
      [[-0.68, 1.78, 0.64], [-0.32, 1.56, 0.86], [0.10, 1.60, 0.90]],
      [[0.70, 1.76, 0.62], [0.34, 1.48, 0.86], [0.02, 1.38, 0.88]],
      [[-0.56, 1.18, 0.68], [-0.22, 1.12, 0.82], [0.04, 1.22, 0.85]],
      [[0.58, 1.14, 0.66], [0.26, 1.06, 0.80], [0.06, 0.94, 0.76]],
      [[-0.24, 1.84, -0.74], [0.08, 1.46, -0.84], [-0.14, 1.04, -0.72]]
    ];
    chestCracks.forEach(pts => {
      K.add(rig.body, K.taperTube(pts, 0.055, 0.024, 4, 7), vein);
    });
    // Glowing mineral core heart embedded in the central fissure
    K.add(rig.body, K.G.oct(0.14, 0), vein, [0.06, 1.54, 0.88], [0.3, 0.4, 0.2], [1.1, 1.35, 0.6]);
    const head = K.grp('head'); head.position.set(0, 2.26, 0.24);
    K.add(head, K.G.craggyRock(0.42), rock, [0, 0, 0], null, [1.10, 0.95, 1.0]);
    K.add(head, K.G.oct(0.092, 0), vein, [-0.16, 0.06, 0.36]);
    K.add(head, K.G.oct(0.092, 0), vein, [0.16, 0.06, 0.36]);
    rig.body.add(head); rig.head = head;

    // Massive craggy rocky shoulders & heavy swinging boulder-fist arms (mapped cleanly to rig.leftArm / rig.rightArm!)
    const buildRockArm = (side, name) => {
      const a = K.makeLimb(1.42, 0.32, 0.36, slate, { end: 'claw', clawMat: rock, restRot: [0.12, 0, -side * 0.14], name });
      // Craggy shoulder boulder + glowing shoulder seam + massive clenched stone fist on the swinging arm!
      K.add(a.userData.poseGroup, K.G.craggyRock(0.46), rock, [side * 0.08, 0.12, 0.04], [0.3, side * 0.4, 0]);
      K.add(a.userData.poseGroup, K.taperTube([[side * 0.12, 0.38, 0.34], [side * 0.26, 0.06, 0.36], [side * 0.18, -0.32, 0.26]], 0.042, 0.018, 4, 5), vein);
      K.add(a.userData.poseGroup, K.G.craggyRock(0.42), rock, [0, -1.42, 0.08], [0.2, 0.5, 0], [1.1, 1.0, 1.15]);
      K.add(a.userData.poseGroup, K.G.oct(0.11, 0), vein, [side * 0.24, -0.58, 0.22]);
      return a;
    };
    const aL = buildRockArm(-1, 'leftArm'); aL.position.set(-0.98, 1.88, 0.06);
    const aR = buildRockArm(1, 'rightArm');  aR.position.set(0.98, 1.88, 0.06);
    rig.body.add(aL, aR); rig.leftArm = aL; rig.rightArm = aR;

    const lL = K.makeLimb(0.98, 0.30, 0.36, rock, { end: 'boot', clawMat: slate, name: 'leftLeg' });
    const lR = K.makeLimb(0.98, 0.30, 0.36, rock, { end: 'boot', clawMat: slate, name: 'rightLeg' });
    lL.position.set(-0.46, 0.96, 0); lR.position.set(0.46, 0.96, 0);
    rig.body.add(lL, lR); rig.leftLeg = lL; rig.rightLeg = lR;

    // Weighty slow magma-seam pulse (keeps Earth heavy & grounded while still alive!)
    rig.onUpdate = (t) => {
      vein.emissiveIntensity = 0.95 + Math.sin(t * 2.1) * 0.32;
    };
    return K.finalize(rig, "Large");
  };

  // 116: Efreeti — crimson-skinned muscular fire genie rising from an animated blazing smoke-and-ember vortex with flaming scimitar & horns (no football-pad shoulders!)
  M["Efreeti"] = (K) => K.buildHumanoid({
    name: "Efreeti", size: "Large", faceStyle: "fiend", skinColor: 0xb82418, skinEmissive: 0x661004,
    armorColor: 0xc28a32, armorMetal: 0.85, clothColor: 0x3a1014, accentColor: 0xffaa28, eyeColor: 0xffee55,
    horns: true, hornScale: 1.05, hornColor: 0x221010, beardColor: 0xff6614, beardGlow: 0xff3300,
    lowerBody: "genieVortex", vortexColor: 0x4a160c, vortexGlow: 0xff5a12, flyHeight: 0.46,
    bareChest: true, bareArms: true,
    rightWeapon: "scimitar", weaponColor: 0xff7722, weaponGlow: 0xff4400, weaponScale: 1.25, width: 1.22, heightMul: 1.18
  });

  // 117: Elemental Cataclysm — gargantuan 4-element maelstrom titan (lava core, storm halo, ice spikes, boulder fists)
  M["Elemental Cataclysm"] = (K) => {
    const rig = K.createRig("Elemental Cataclysm");
    const magma = K.mat(0xff4410, { emissive: 0xff3300, emissiveIntensity: 1.1, rough: 0.35 });
    const basalt = K.mat(0x28242c, { rough: 0.9 });
    const ice = K.mat(0x77eeff, { emissive: 0x33aadd, emissiveIntensity: 0.6, transparent: true, opacity: 0.82 });
    const storm = K.mat(0x6688ff, { emissive: 0x4466ff, emissiveIntensity: 0.85, transparent: true, opacity: 0.72 });
    rig.floating = true; rig.flyHeight = 0.55;
    K.add(rig.body, K.G.ico(1.25, 1), basalt, [0, 2.0, 0]);
    K.add(rig.body, K.G.sphere(1.05, 12, 8), magma, [0, 2.0, 0]);
    const ring1 = K.grp('catRing1'); ring1.position.set(0, 1.95, 0);
    K.add(ring1, K.G.torus(2.15, 0.14, 7, 22), storm, [0, 0, 0], [0.4, 0, 0.25]);
    const ring2 = K.grp('catRing2'); ring2.position.set(0, 2.25, 0);
    K.add(ring2, K.G.torus(1.75, 0.10, 7, 22), ice, [0, 0, 0], [-0.45, 0.5, 0]);
    rig.body.add(ring1, ring2);
    rig.animatedParts.push(ring1, ring2);
    rig.onUpdate = (t) => {
      ring1.rotation.y = t * 1.6;
      ring2.rotation.y = -t * 2.1;
      magma.emissiveIntensity = 1.05 + Math.sin(t * 5.2) * 0.28;
    };
    for (let i = 0; i < 8; i++) {
      const ang = (i / 8) * Math.PI * 2;
      K.add(rig.body, K.G.cone(0.28, 1.1, 5), i % 2 === 0 ? ice : magma, [Math.cos(ang) * 1.15, 2.65, Math.sin(ang) * 1.15], [0, 0, -Math.cos(ang) * 0.65]);
    }
    const head = K.grp('head'); head.position.set(0, 3.25, 0.25);
    K.add(head, K.G.oct(0.58, 0), basalt, [0, 0, 0]);
    K.add(head, K.G.sphere(0.14, 7, 6), ice, [-0.20, 0.08, 0.42]);
    K.add(head, K.G.sphere(0.14, 7, 6), magma, [0.20, 0.08, 0.42]);
    rig.body.add(head); rig.head = head;
    const aL = K.makeLimb(1.9, 0.36, 0.42, basalt, { end: 'claw', clawMat: ice, name: 'leftArm' });
    const aR = K.makeLimb(1.9, 0.36, 0.42, basalt, { end: 'claw', clawMat: magma, name: 'rightArm' });
    aL.position.set(-1.35, 2.55, 0); aR.position.set(1.35, 2.55, 0);
    rig.body.add(aL, aR); rig.leftArm = aL; rig.rightArm = aR;
    return K.finalize(rig, "Gargantuan");
  };

  // 118: Empyrean Iota — luminous floating celestial polyhedron wisp ringed by golden orbit bands
  M["Empyrean Iota"] = (K) => {
    const rig = K.createRig("Empyrean Iota");
    const core = K.mat(0xfff2a8, { emissive: 0xffcc44, emissiveIntensity: 1.2, rough: 0.15 });
    const gold = K.mat(0xe6b840, { metal: 0.9, rough: 0.2, emissive: 0xaa7711, emissiveIntensity: 0.45 });
    rig.floating = true; rig.flyHeight = 0.72;
    K.add(rig.body, K.G.oct(0.45, 0), core, [0, 0.65, 0]);
    K.add(rig.body, K.G.torus(0.72, 0.045, 6, 22), gold, [0, 0.65, 0], [0.6, 0.2, 0]);
    K.add(rig.body, K.G.torus(0.62, 0.035, 6, 22), gold, [0, 0.65, 0], [-0.5, 0.8, 0.3]);
    rig.head = rig.body;
    return K.finalize(rig, "Medium");
  };

  // 119: Empyrean — towering marble-and-gold celestial demigod titan with radiant crown, cape & sacred maul
  M["Empyrean"] = (K) => K.buildHumanoid({
    name: "Empyrean", size: "Huge", helm: "crown", helmColor: 0xf4cc50, skinColor: 0xe6d4bc,
    armorColor: 0xf2ece0, armorMetal: 0.45, clothColor: 0x8a1e2e, accentColor: 0xf6cf52, eyeColor: 0xfff8aa,
    hairColor: 0xfff0c8, halo: true, cape: true, pauldrons: true,
    rightWeapon: "maul", weaponColor: 0xffe478, weaponGlow: 0xffbb22, weaponScale: 1.25, width: 1.24, heightMul: 1.22
  });

  // 120: Erinyes — armored fallen-angel devil with black feathered wings, iron plate, glowing sword & magic rope
  M["Erinyes"] = (K) => K.buildHumanoid({
    name: "Erinyes", size: "Medium", helm: "horned", helmColor: 0x26222a, hornColor: 0xaa2828,
    skinColor: 0xd0a89a, armorColor: 0x2c2630, armorMetal: 0.85, clothColor: 0x7a1620, accentColor: 0xc8a048,
    eyeColor: 0xff3322, pauldrons: true, wings: "feathered", wingSpan: 2.35, wingColor: 0x1c1822, wingBoneColor: 0x5c1820,
    rightWeapon: "longsword", weaponColor: 0xd84444, weaponGlow: 0xaa1111, leftWeapon: "whip", leftWeaponColor: 0xd8b878,
    width: 0.96, heightMul: 1.08
  });

  // 121: Ettercap — MENACE PASS: hunched predatory arachnid-humanoid with sunken 6-eye crimson cluster, glossy venomous chelicerae mandibles, hunched chitin ridge & web-spinneret abdomen!
  M["Ettercap"] = (K) => K.buildHumanoid({
    name: "Ettercap", size: "Medium", skinColor: 0x4e3c52, skinTex: "chitin", skinRough: 0.56,
    armorColor: 0x36283a, armorTex: "chitin", clothColor: 0x241a28,
    accentColor: 0x7c2a42, eyeColor: 0xff2218, predatorEyes: true, slitEyes: true,
    hunch: 0.40, bellyBulge: true, bareArms: true,
    armEnd: "claw", footEnd: "claw", digitigrade: true, width: 1.12, heightMul: 0.96,
    extraFn: (rig, torso, ctx) => {
      const chit = K.mat(0x281c2c, { rough: 0.30, metal: 0.26, tex: 'chitin' });
      const fangM = K.mat(0x1a141c, { rough: 0.18, metal: 0.38, tex: 'bone' });
      const venomEye = K.mat(0xff2814, { emissive: 0xdd1208, emissiveIntensity: 1.15, tex: 'none' });
      // Heavy overhanging arachnid chitinous brow-carapace + 4 gleaming secondary spider ocelli!
      K.addBrowRidge(rig.head, { scale: 1.04, mat: chit, xInner: 0.04, xMid: 0.16, xOut: 0.27, yInner: 0.18, yPeak: 0.25, yBack: 0.20, zFront: 0.29, zMid: 0.24, zBack: 0.02, rStart: 0.042, rEnd: 0.020 });
      [[-0.14, 0.22, 0.25], [-0.05, 0.24, 0.27], [0.05, 0.24, 0.27], [0.14, 0.22, 0.25]].forEach(([ex, ey, ez]) => {
        K.add(rig.head, K.G.sphere(0.032, 6, 5), venomEye, [ex, ey, ez]);
      });
      // Glossy curved venomous spider chelicerae mandibles jutting forward from the jaw!
      for (const sx of [-1, 1]) {
        K.add(rig.jaw, K.taperTube([[sx * 0.11, 0.04, 0.16], [sx * 0.18, -0.02, 0.32], [sx * 0.08, -0.10, 0.40]], 0.042, 0.010, 5, 6), fangM);
        K.add(torso, K.G.featherBlade(), chit, [sx * 0.22, 0.62, -0.06], [-0.48, sx * 0.35, -sx * 0.78], [0.32, 0.38, 0.28]);
      }
      // Bulbous bristled spider-spinneret abdomen on back
      K.add(torso, K.G.sphere(0.44, 9, 7), chit, [0, 0.16, -0.46], null, [0.94, 0.88, 1.38]);
    }
  });

  // 122: Ettin — hulking TWO-HEADED giant brute carrying both a battleaxe AND a spiked morningstar!
  M["Ettin"] = (K) => K.buildHumanoid({
    name: "Ettin", size: "Large", twoHeads: true, skinColor: 0x9c826e, armorColor: 0x5c4430,
    clothColor: 0x443222, accentColor: 0x8e7c64, eyeColor: 0xdd8822, hairColor: 0x38281c, tusks: true,
    bellyBulge: true, bareArms: true, rightWeapon: "battleaxe", leftWeapon: "morningstar", width: 1.42, heightMul: 1.12
  });

  // 123: Faerie Dragon Adult — iridescent violet-indigo miniature dragon with huge butterfly insect wings!
  M["Faerie Dragon Adult"] = (K) => K.buildDragon({
    name: "Faerie Dragon Adult", size: "Tiny", age: "young",
    color: 0x6e36b8, bellyColor: 0xd478ff, accentColor: 0xff88dd, hornColor: 0xf4cc58, wingColor: 0xaa66ff, eyeColor: 0xffee55,
    wingStyle: "insect", translucentWings: true, hornStyle: "whiskers", hornLen: 0.65, wingMul: 1.25, tailTip: "fin"
  });

  // 124: Faerie Dragon Youth — bright emerald-cyan sprite dragonling with compact translucent butterfly wings
  M["Faerie Dragon Youth"] = (K) => K.buildDragon({
    name: "Faerie Dragon Youth", size: "Tiny", age: "wyrmling",
    color: 0x28b878, bellyColor: 0x88f0c8, accentColor: 0xffee55, hornColor: 0x55eeaa, wingColor: 0x66ffdd, eyeColor: 0xffee44,
    wingStyle: "insect", translucentWings: true, hornStyle: "finCrest", hornLen: 0.45, tailTip: "none"
  });

  // 125: Fire Elemental — REBUILT LIVING WILDFIRE: 8 animated swaying translucent flame tongues mapped to rig.eyestalks + pulsing ember core + rotating spark halo + sweeping fire-whip arms + live flame flicker!
  M["Fire Elemental"] = (K) => {
    const rig = K.createRig("Fire Elemental");
    const ashCore = K.mat(0x28120c, { rough: 0.90, tex: 'stone', emissive: 0xaa2200, emissiveIntensity: 0.72 });
    const innerCore = K.mat(0xfff6a8, { emissive: 0xffee55, emissiveIntensity: 1.65, rough: 0.14, tex: 'none' });
    const flameMid = K.mat(0xff8c14, { emissive: 0xff6200, emissiveIntensity: 1.30, transparent: true, opacity: 0.80, rough: 0.18, tex: 'none', doubleSided: true });
    const flameOuter = K.mat(0xe62e08, { emissive: 0xcc2200, emissiveIntensity: 1.15, transparent: true, opacity: 0.54, rough: 0.22, tex: 'none', doubleSided: true });
    rig.floating = true; rig.flyHeight = 0.26;

    // Jagged charred cinder hearth + pulsing white-hot inner plasma core
    K.add(rig.body, K.G.craggyRock(0.42), ashCore, [0, 0.96, 0], [0.2, 0.4, 0], [0.95, 1.35, 0.85]);
    const coreGrp = K.grp('fireCore'); coreGrp.position.set(0, 1.22, 0.04);
    K.add(coreGrp, K.G.oct(0.38, 1), innerCore, [0, 0, 0], [0.1, 0.3, 0], [0.85, 1.48, 0.82]);
    rig.body.add(coreGrp); rig.animatedParts.push(coreGrp);

    // 8 layered translucent flame tongues mapped to rig.eyestalks (so they sway continuously in idle + flicker/stretch in onUpdate!)
    const flameTongues = [];
    for (let i = 0; i < 8; i++) {
      const ang = (i / 8) * Math.PI * 2;
      const outer = i % 2 === 0;
      const rBase = outer ? 0.54 : 0.32;
      const hTop = (outer ? 2.15 : 2.55) + (i % 3) * 0.26;
      const tGrp = K.grp('flameTongue_' + i);
      tGrp.position.set(Math.cos(ang) * rBase, 0.18 + (i % 2) * 0.16, Math.sin(ang) * rBase);
      const pts = [
        [0, 0, 0],
        [Math.cos(ang + 0.5) * 0.24, hTop * 0.38, Math.sin(ang + 0.5) * 0.24],
        [Math.cos(ang + 1.0) * 0.10 - Math.cos(ang) * rBase * 0.4, hTop * 0.72, Math.sin(ang + 1.0) * 0.10 - Math.sin(ang) * rBase * 0.4],
        [-Math.cos(ang) * rBase * 0.65, hTop, -Math.sin(ang) * rBase * 0.65]
      ];
      K.add(tGrp, K.taperTube(pts, outer ? 0.21 : 0.17, 0.012, 6, 8), outer ? flameOuter : flameMid);
      rig.body.add(tGrp);
      rig.eyestalks.push(tGrp); // Free continuous idle swaying!
      flameTongues.push(tGrp);
    }

    // Swirling orbiting rising ember sparks
    const sparkHalo = K.grp('fireSparks'); sparkHalo.position.set(0, 0.95, 0);
    for (let i = 0; i < 6; i++) {
      const ang = (i / 6) * Math.PI * 2;
      K.add(sparkHalo, K.G.oct(0.075, 0), innerCore, [Math.cos(ang) * 0.82, ((i % 3) - 1) * 0.52, Math.sin(ang) * 0.82]);
    }
    rig.body.add(sparkHalo); rig.animatedParts.push(sparkHalo);

    // Blazing crowned fire visage
    const head = K.grp('head'); head.position.set(0, 2.08, 0.18);
    K.add(head, K.G.craggyRock(0.32), ashCore, [0, 0.04, 0], null, [0.95, 1.15, 0.92]);
    for (let i = 0; i < 5; i++) {
      const a = (i - 2) * 0.42;
      K.add(head, K.G.featherBlade(), i % 2 ? innerCore : flameMid, [Math.sin(a) * 0.18, 0.28, -0.06], [-0.35, -a, -a * 0.5], [0.55, 0.72, 0.45]);
    }
    K.addDetailedEye(head, 0.085, innerCore, [-0.14, 0.08, 0.26], { noPupil: true, noSocket: true, lean: true });
    K.addDetailedEye(head, 0.085, innerCore, [0.14, 0.08, 0.26], { noPupil: true, noSocket: true, lean: true });
    rig.body.add(head); rig.head = head;

    // Sweeping curved living flame-whip arms
    const aL = K.makeCurvedTentacle([[0, 0, 0], [-0.42, 0.12, 0.20], [-0.88, -0.08, 0.52], [-1.14, 0.24, 0.78]], 0.20, 0.025, flameMid, { rings: 3, name: 'leftArm' });
    const aR = K.makeCurvedTentacle([[0, 0, 0], [0.42, 0.12, 0.20], [0.88, -0.08, 0.52], [1.14, 0.24, 0.78]], 0.20, 0.025, flameMid, { rings: 3, name: 'rightArm' });
    aL.position.set(-0.52, 1.62, 0.04); aR.position.set(0.52, 1.62, 0.04);
    rig.body.add(aL, aR); rig.leftArm = aL; rig.rightArm = aR;

    // Real-time roaring wildfire flicker, flame-tongue stretching & rising spark orbit!
    rig.onUpdate = (t) => {
      for (let i = 0; i < flameTongues.length; i++) {
        const lick = 0.84 + Math.sin(t * 7.8 + i * 1.45) * 0.22 + Math.cos(t * 13.0 + i * 2.1) * 0.08;
        flameTongues[i].scale.set(1.0 + (1.0 - lick) * 0.25, lick, 1.0 + (1.0 - lick) * 0.25);
      }
      const pulse = 0.92 + Math.sin(t * 9.5) * 0.14;
      coreGrp.scale.set(pulse, 0.94 + Math.cos(t * 8.2) * 0.12, pulse);
      coreGrp.rotation.y = t * 1.8;
      sparkHalo.rotation.y = t * 2.6;
      sparkHalo.position.y = 0.95 + Math.sin(t * 4.0) * 0.18;
      flameMid.emissiveIntensity = 1.25 + Math.sin(t * 14.0) * 0.32;
      flameOuter.emissiveIntensity = 1.10 + Math.cos(t * 11.5) * 0.28;
      innerCore.emissiveIntensity = 1.55 + Math.sin(t * 16.0) * 0.30;
    };
    return K.finalize(rig, "Large");
  };

  // 126: Fire Giant — colossal broad-shouldered volcanic warlord in blackened forged iron plate with flaming greatsword
  M["Fire Giant"] = (K) => K.buildHumanoid({
    name: "Fire Giant", size: "Huge", skinColor: 0x382824, armorColor: 0x2c2426, armorMetal: 0.86,
    clothColor: 0x8a2210, accentColor: 0xff6618, eyeColor: 0xffaa22, hairColor: 0xff5510,
    beardColor: 0xe64810, beardGlow: 0xcc2800, pauldrons: true, spikedPauldrons: true,
    rightWeapon: "greatsword", weaponColor: 0xff6618, weaponGlow: 0xff3300, weaponScale: 1.25, width: 1.44, heightMul: 1.12
  });

  // 127: Flameskull — floating emerald-fire-wreathed grinning human skull!
  M["Flameskull"] = (K) => {
    const rig = K.createRig("Flameskull");
    const bone = K.mat(0xd8ceb8, { rough: 0.5 });
    const flame = K.mat(0x44ff66, { emissive: 0x22ee44, emissiveIntensity: 1.35, transparent: true, opacity: 0.86 });
    const core = K.mat(0xccffaa, { emissive: 0x88ff66, emissiveIntensity: 1.4 });
    rig.floating = true; rig.flyHeight = 0.88;
    const { head, jaw } = K.makeHumanoidHead({ scale: 1.45, skinMat: bone, eyeMat: core, skull: true, flameMat: flame });
    head.position.set(0, 0.62, 0);
    rig.body.add(head); rig.head = head; rig.jaw = jaw;
    const flames = [];
    for (let i = 0; i < 6; i++) {
      const ang = (i / 6) * Math.PI * 2;
      const fg = K.grp('fskullFlame_' + i);
      fg.position.set(Math.cos(ang) * 0.24, 0.88, Math.sin(ang) * 0.24);
      K.add(fg, K.taperTube([[0, 0, 0], [Math.cos(ang) * 0.08, 0.34, Math.sin(ang) * 0.08], [0, 0.72, 0]], 0.12, 0.01, 5, 6), flame);
      rig.body.add(fg); rig.eyestalks.push(fg); flames.push(fg);
    }
    rig.onUpdate = (t) => {
      for (let i = 0; i < flames.length; i++) {
        flames[i].scale.y = 0.85 + Math.sin(t * 9.0 + i * 1.4) * 0.22;
      }
      flame.emissiveIntensity = 1.25 + Math.sin(t * 13.0) * 0.30;
    };
    return K.finalize(rig, "Tiny");
  };

  // 128: Flesh Golem — hulking stitched-together patchwork brute with neck bolts, metal staples & mismatched shoulders
  M["Flesh Golem"] = (K) => K.buildHumanoid({
    name: "Flesh Golem", size: "Medium", skinColor: 0x8c9678, armorColor: 0x6c6e5e, clothColor: 0x3c342e,
    accentColor: 0x7e8896, eyeColor: 0xffee55, hairColor: 0x1e1c20, bareArms: true, hunch: 0.14, width: 1.36, heightMul: 1.15,
    extraFn: (rig, torso) => {
      const boltM = K.mat(0x8c94a0, { metal: 0.9, rough: 0.25 });
      K.add(rig.head, K.G.cyl(0.04, 0.04, 0.72, 6), boltM, [0, -0.02, 0], [0, 0, Math.PI / 2]);
      K.add(torso, K.G.box(0.52, 0.05, 0.05), boltM, [0, 0.45, 0.26], [0, 0, 0.35]);
    }
  });

  // 129: Flumph — adorable hovering pastel-blue jellyfish saucer with twin stalked eyes & hanging tentacles!
  M["Flumph"] = (K) => {
    const rig = K.createRig("Flumph");
    const cap = K.mat(0xdce6f2, { rough: 0.45 });
    const glow = K.mat(0x78c8ff, { emissive: 0x44aaff, emissiveIntensity: 0.75 });
    const eyeM = K.mat(0x1a1e28, { rough: 0.2 });
    rig.floating = true; rig.flyHeight = 0.75;
    K.add(rig.body, K.G.sphere(0.62, 14, 10), cap, [0, 0.65, 0], null, [1.28, 0.42, 1.28]);
    K.add(rig.body, K.G.torus(0.68, 0.06, 6, 18), glow, [0, 0.62, 0], [Math.PI / 2, 0, 0]);
    for (const sx of [-1, 1]) {
      const es = K.makeChain(3, 0.04, 0.025, 0.14, cap, { dir: [sx * 0.35, 0.9, 0.3], tip: 'eye', tipMat: eyeM, name: 'flumphEye_' + sx });
      es.position.set(sx * 0.24, 0.85, 0.30);
      rig.body.add(es); rig.eyestalks.push(es);
    }
    for (let i = 0; i < 8; i++) {
      const ang = (i / 8) * Math.PI * 2;
      const tn = K.makeChain(4, 0.035, 0.015, 0.16, cap, { dir: [Math.cos(ang) * 0.15, -0.95, Math.sin(ang) * 0.15], name: 'flumphTent_' + i });
      tn.position.set(Math.cos(ang) * 0.38, 0.48, Math.sin(ang) * 0.38);
      rig.body.add(tn); rig.tentacles.push(tn);
    }
    rig.head = rig.body;
    return K.finalize(rig, "Small");
  };

  // 130: Fomorian — grotesquely asymmetric cursed Underdark giant with one giant glowing evil eye & oversized arm
  M["Fomorian"] = (K) => K.buildHumanoid({
    name: "Fomorian", size: "Huge", skinColor: 0x7e6a7c, armorColor: 0x4c3a4c, clothColor: 0x362632,
    accentColor: 0xb048c8, eyeColor: 0xff33aa, hunch: 0.35, bellyBulge: true, bareArms: true,
    rightWeapon: "greatclub", weaponColor: 0x5c5458, width: 1.38, heightMul: 1.12,
    extraFn: (rig, torso, ctx) => {
      // Giant malformed evil eye + asymmetric bulging shoulder
      K.add(rig.head, K.G.sphere(0.14, 9, 7), K.mat(0xff44cc, { emissive: 0xdd11aa, emissiveIntensity: 1.1 }), [0.14, 0.18, 0.25]);
      K.add(torso, K.G.sphere(0.42, 8, 6), ctx.skin, [-0.48, 0.72, -0.05]);
    }
  });

  // 131: Frost Giant — towering pale-blue viking giant with horned ice-iron helm, white braided beard & huge frost greataxe
  M["Frost Giant"] = (K) => K.buildHumanoid({
    name: "Frost Giant", size: "Huge", helm: "horned", helmColor: 0x62788c, hornColor: 0xe6f2fa,
    skinColor: 0x86a8c4, armorColor: 0x485c70, armorMetal: 0.65, clothColor: 0xd0dce8, accentColor: 0x77ddff,
    eyeColor: 0x88eeff, beardColor: 0xeaf4ff, cape: true, pauldrons: true,
    rightWeapon: "greataxe", weaponColor: 0x99e8ff, weaponGlow: 0x44bbee, weaponScale: 1.25, width: 1.34, heightMul: 1.20
  });

  // 132: Gas Spore Fungus — floating beholder-mimicking mottled spore globe with false-eye bumps & hanging roots
  M["Gas Spore Fungus"] = (K) => {
    const rig = K.createRig("Gas Spore Fungus");
    const spore = K.mat(0x6c6e58, { rough: 0.88 });
    const pustule = K.mat(0x9cb448, { emissive: 0x557718, emissiveIntensity: 0.45 });
    rig.floating = true; rig.flyHeight = 0.65;
    K.add(rig.body, K.G.ico(0.85, 2), spore, [0, 0.9, 0]);
    for (let i = 0; i < 8; i++) {
      const ang = (i / 8) * Math.PI * 2;
      K.add(rig.body, K.G.sphere(0.18, 8, 6), pustule, [Math.cos(ang) * 0.76, 0.95 + (i % 3 - 1) * 0.25, Math.sin(ang) * 0.76]);
      const r = K.makeChain(3, 0.04, 0.015, 0.22, spore, { dir: [Math.cos(ang) * 0.2, -0.95, Math.sin(ang) * 0.2], name: 'gsRoot_' + i });
      r.position.set(Math.cos(ang) * 0.42, 0.35, Math.sin(ang) * 0.42);
      rig.body.add(r); rig.tentacles.push(r);
    }
    rig.head = rig.body;
    return K.finalize(rig, "Large");
  };

  // 133: Shrieker Fungus — tall pale-purple trumpet-capped cavern mushroom with wide gaping sonic bell!
  M["Shrieker Fungus"] = (K) => {
    const rig = K.createRig("Shrieker Fungus");
    const stalk = K.mat(0x887492, { rough: 0.85 });
    const cap = K.mat(0x5c3e72, { rough: 0.78 });
    const inner = K.mat(0xb884cc, { emissive: 0x774499, emissiveIntensity: 0.55 });
    K.add(rig.body, K.G.cyl(0.28, 0.44, 1.35, 10), stalk, [0, 0.68, 0]);
    const head = K.grp('head'); head.position.set(0, 1.35, 0);
    K.add(head, K.G.cone(0.82, 0.65, 12), cap, [0, 0.25, 0]);
    K.add(head, K.G.torus(0.45, 0.08, 6, 16), inner, [0, 0.05, 0.35]);
    rig.body.add(head); rig.head = head;
    return K.finalize(rig, "Medium");
  };

  // 134: Violet Fungus — deep violet cavern toadstool with 4 lashing necrotic whip-tendrils beneath its cap
  M["Violet Fungus"] = (K) => {
    const rig = K.createRig("Violet Fungus");
    const stalk = K.mat(0x6e4484, { rough: 0.82 });
    const cap = K.mat(0x4a2066, { rough: 0.72 });
    const tendril = K.mat(0x9a48c8, { emissive: 0x551878, emissiveIntensity: 0.4 });
    K.add(rig.body, K.G.cyl(0.26, 0.36, 1.25, 9), stalk, [0, 0.62, 0]);
    K.add(rig.body, K.G.sphere(0.68, 12, 8), cap, [0, 1.32, 0], null, [1.15, 0.58, 1.15]);
    for (let i = 0; i < 4; i++) {
      const ang = (i / 4) * Math.PI * 2 + 0.4;
      const tn = K.makeChain(5, 0.06, 0.02, 0.25, tendril, { dir: [Math.cos(ang) * 0.7, 0.1, Math.sin(ang) * 0.7], name: 'vfTent_' + i });
      tn.position.set(Math.cos(ang) * 0.25, 1.08, Math.sin(ang) * 0.25);
      rig.body.add(tn); rig.tentacles.push(tn);
    }
    rig.head = rig.body;
    return K.finalize(rig, "Medium");
  };

  // 135: Violet Fungus Necrohulk — towering shambling undead corpse overgrown with giant glowing purple mushrooms!
  M["Violet Fungus Necrohulk"] = (K) => K.buildHumanoid({
    name: "Violet Fungus Necrohulk", size: "Large", skinColor: 0x543c5e, armorColor: 0x3c2448,
    clothColor: 0x2e1838, accentColor: 0xb852e8, eyeColor: 0xdd66ff, hunch: 0.28, bareArms: true,
    armEnd: "claw", width: 1.40, heightMul: 1.12,
    extraFn: (rig, torso, ctx) => {
      const capM = K.mat(0x6a2892, { emissive: 0x441268, emissiveIntensity: 0.55 });
      K.add(torso, K.G.sphere(0.45, 9, 6), capM, [-0.52, 0.92, -0.05], null, [1.2, 0.5, 1.2]);
      K.add(torso, K.G.sphere(0.38, 9, 6), capM, [0.48, 0.85, -0.08], null, [1.2, 0.5, 1.2]);
      K.add(rig.head, K.G.sphere(0.42, 9, 6), capM, [0, 0.38, 0], null, [1.25, 0.52, 1.25]);
    }
  });

  // 136: Galeb Duhr — spherical animated granite boulder with stubby rocky arms, legs & mossy ridge brow!
  M["Galeb Duhr"] = (K) => {
    const rig = K.createRig("Galeb Duhr");
    const rock = K.mat(0x7c7468, { rough: 0.95 });
    const moss = K.mat(0x4c6838, { rough: 0.9 });
    const eyeM = K.mat(0xffbb33, { emissive: 0xff8811, emissiveIntensity: 0.9 });
    K.add(rig.body, K.G.dod(0.88, 1), rock, [0, 1.05, 0]);
    K.add(rig.body, K.G.dod(0.55, 0), moss, [0, 1.62, -0.15], null, [1.3, 0.45, 1.0]);
    const head = K.grp('head'); head.position.set(0, 1.18, 0.72);
    K.add(head, K.G.oct(0.09, 0), eyeM, [-0.24, 0.14, 0.08]);
    K.add(head, K.G.oct(0.09, 0), eyeM, [0.24, 0.14, 0.08]);
    const jaw = K.grp('jaw'); jaw.position.set(0, -0.18, 0.04);
    K.add(jaw, K.G.box(0.52, 0.16, 0.22), rock, [0, -0.06, 0.04]);
    head.add(jaw); rig.body.add(head); rig.head = head; rig.jaw = jaw;
    const aL = K.makeLimb(0.85, 0.20, 0.24, rock, { end: 'hand', name: 'leftArm' });
    const aR = K.makeLimb(0.85, 0.20, 0.24, rock, { end: 'hand', name: 'rightArm' });
    aL.position.set(-0.85, 1.05, 0.15); aR.position.set(0.85, 1.05, 0.15);
    rig.body.add(aL, aR); rig.leftArm = aL; rig.rightArm = aR;
    const lL = K.makeLimb(0.55, 0.22, 0.26, rock, { end: 'boot', name: 'leftLeg' });
    const lR = K.makeLimb(0.55, 0.22, 0.26, rock, { end: 'boot', name: 'rightLeg' });
    lL.position.set(-0.40, 0.48, 0); lR.position.set(0.40, 0.48, 0);
    rig.body.add(lL, lR); rig.leftLeg = lL; rig.rightLeg = lR;
    return K.finalize(rig, "Medium");
  };

  // 137: Gargoyle — crouched horned granite statue-fiend with stone bat wings, curved claws & pointed tail
  M["Gargoyle"] = (K) => K.buildHumanoid({
    name: "Gargoyle", size: "Medium", skinColor: 0x747678, skinRough: 0.92, armorColor: 0x626668, armorRough: 0.94,
    clothColor: 0x4c5054, accentColor: 0x909498, eyeColor: 0xff9922, horns: true, hornScale: 1.1, hornColor: 0x585c60,
    hunch: 0.28, bareArms: true, armEnd: "claw", footEnd: "claw", digitigrade: true,
    wings: "bat", wingSpan: 2.05, wingColor: 0x64686c, wingBoneColor: 0x52565a, tail: true, tailTip: "spade", width: 1.12, heightMul: 0.98
  });

  // 138: Gelatinous Cube — ICONIC beveled shimmering translucent acid cube with suspended sculpted skeleton, curved sword, heater shield, coins & bubbles!
  M["Gelatinous Cube"] = (K) => {
    const rig = K.createRig("Gelatinous Cube");
    const gel = K.mat(0x5ae896, { rough: 0.08, metal: 0.08, transparent: true, opacity: 0.42, emissive: 0x1a7842, emissiveIntensity: 0.38, doubleSided: true });
    const innerGel = K.mat(0x88ffbb, { rough: 0.06, transparent: true, opacity: 0.22, emissive: 0x33aa66, emissiveIntensity: 0.3 });
    const bone = K.mat(0xeee4cc, { rough: 0.58 });
    const steel = K.mat(0xb8c4d2, { metal: 0.88, rough: 0.24 });
    const gold = K.mat(0xeec244, { metal: 0.9, rough: 0.22 });
    const bubble = K.mat(0xd4ffec, { transparent: true, opacity: 0.58, rough: 0.06 });
    // Sculpted slightly undulating beveled translucent cube
    const cubeGeo = K.extrudeShape([[-0.98, -0.98], [0.98, -0.98], [0.98, 0.98], [-0.98, 0.98]], 1.96, 0.08);
    K.add(rig.body, cubeGeo, gel, [0, 1.06, 0]);
    K.add(rig.body, K.G.box(1.78, 1.78, 1.78), innerGel, [0, 1.06, 0]);
    // Suspended anatomical skull + ribcage + beveled broadsword + heater shield + treasure!
    const { head: skull } = K.makeHumanoidHead({ scale: 0.88, skinMat: bone, skull: true, eyeMat: K.mat(0x162418) });
    skull.position.set(0.18, 1.38, 0.22); skull.rotation.set(0.32, 0.42, -0.22);
    rig.body.add(skull); rig.head = skull;
    for (let r = 0; r < 4; r++) {
      K.add(rig.body, K.G.torus(0.24 - r * 0.015, 0.028, 6, 14), bone, [-0.15, 0.78 + r * 0.13, -0.08], [Math.PI / 2 + 0.2, 0.3, 0]);
    }
    const sw = K.makeWeapon('longsword', steel, K.mat(0x6a4824), 0.96);
    sw.position.set(-0.46, 0.74, 0.36); sw.rotation.set(0.4, 0.2, -0.78);
    rig.body.add(sw);
    const sh = K.makeWeapon('shield', steel, gold, 0.92);
    sh.position.set(0.50, 0.70, -0.30); sh.rotation.set(0.3, 0.8, 0.4);
    rig.body.add(sh);
    for (let i = 0; i < 10; i++) {
      K.add(rig.body, K.G.sphere(0.06 + (i % 3) * 0.045, 9, 7), i < 3 ? gold : bubble,
        [Math.sin(i * 2.1) * 0.68, 0.38 + i * 0.16, Math.cos(i * 1.7) * 0.68]);
    }
    return K.finalize(rig, "Large");
  };

  // 139: Ghast — gaunt putrid-green undead predator with elongated claws, sunken jaws & foul stench aura
  M["Ghast"] = (K) => K.buildHumanoid({
    name: "Ghast", size: "Medium", skinColor: 0x6c7c58, armorColor: 0x48523e, clothColor: 0x38342e,
    accentColor: 0x82b844, eyeColor: 0xd8ff33, hunch: 0.32, bareArms: true, armLenMul: 1.18,
    armEnd: "claw", footEnd: "claw", tusks: true, width: 0.94, heightMul: 1.02
  });

  // 140: Ghast Gravecaller — hooded necromantic ghast high-priest in tattered grave-shroud with bone skull-staff
  M["Ghast Gravecaller"] = (K) => K.buildHumanoid({
    name: "Ghast Gravecaller", size: "Medium", helm: "hood", helmColor: 0x263228,
    skinColor: 0x5c6e4e, armorColor: 0x2a342a, clothColor: 0x222c24, accentColor: 0x66ff77, eyeColor: 0x66ff66,
    lowerBody: "robe", cape: true, hunch: 0.20, armEnd: "claw",
    rightWeapon: "staff", weaponColor: 0x55ff66, weaponGlow: 0x22dd44, width: 1.0, heightMul: 1.08
  });

  // 141: Ghost — luminous pale-blue translucent phantom in tattered spectral cloak floating silently
  M["Ghost"] = (K) => K.buildHumanoid({
    name: "Ghost", size: "Medium", ghostly: true, lowerBody: "ghostTail", flyHeight: 0.58,
    skinColor: 0xc2e4f8, skinEmissive: 0x5599cc, armorColor: 0x88bcd8, clothColor: 0x6898b8, accentColor: 0xe6f8ff,
    eyeColor: 0xffffff, cape: true, collar: true, width: 0.94, heightMul: 1.06,
    leftArmPose: [-0.85], rightArmPose: [-0.85]
  });

  // 142: Ghoul — hunched corpse-pale scavenger with tattered rags, blood-stained claws & feral crouch
  M["Ghoul"] = (K) => K.buildHumanoid({
    name: "Ghoul", size: "Medium", skinColor: 0x888476, armorColor: 0x58524a, clothColor: 0x3e3830,
    accentColor: 0x9c2824, eyeColor: 0xff4422, hunch: 0.38, bareArms: true, armEnd: "claw", footEnd: "claw",
    width: 0.88, heightMul: 0.92
  });

  // 143: Lacedon Ghoul — amphibious barnacle-crusted aquatic ghoul with dorsal spine fins & webbed claws
  M["Lacedon Ghoul"] = (K) => K.buildHumanoid({
    name: "Lacedon Ghoul", size: "Medium", skinColor: 0x46746c, armorColor: 0x305852, clothColor: 0x24423c,
    accentColor: 0x76b8a8, eyeColor: 0x88ffee, hunch: 0.34, bareArms: true, armEnd: "claw", footEnd: "claw",
    width: 0.92, heightMul: 0.94,
    extraFn: (rig, torso, ctx) => {
      for (let i = 0; i < 4; i++) {
        K.add(torso, K.G.cone(0.06, 0.36, 4), ctx.accent, [0, 0.65 - i * 0.16, -0.22], [-0.9, 0, 0], [0.25, 1, 1.3]);
      }
    }
  });

  // 144: Gibbering Mouther — grotesque amorphous fleshy mass covered in dozens of staring eyes & snapping mouths!
  M["Gibbering Mouther"] = (K) => {
    const rig = K.createRig("Gibbering Mouther");
    const flesh = K.mat(0x985a5e, { rough: 0.38 });
    const gum = K.mat(0x6e2028, { rough: 0.3 });
    const white = K.mat(0xf4efe2, { rough: 0.2 });
    const pupil = K.mat(0x141018, { rough: 0.1 });
    K.add(rig.body, K.G.sphere(0.95, 14, 10), flesh, [0, 0.58, 0], null, [1.2, 0.72, 1.15]);
    K.add(rig.body, K.G.sphere(0.58, 10, 8), flesh, [-0.32, 0.95, 0.15]);
    K.add(rig.body, K.G.sphere(0.52, 10, 8), flesh, [0.35, 0.88, -0.10]);
    for (let i = 0; i < 12; i++) {
      const ang = (i / 12) * Math.PI * 2;
      const y = 0.55 + (i % 3) * 0.26;
      const r = 0.88 - (i % 3) * 0.14;
      if (i % 2 === 0) {
        // Staring eye
        K.add(rig.body, K.G.sphere(0.11, 8, 6), white, [Math.cos(ang) * r, y, Math.sin(ang) * r]);
        K.add(rig.body, K.G.sphere(0.055, 6, 5), pupil, [Math.cos(ang) * (r + 0.08), y, Math.sin(ang) * (r + 0.08)]);
      } else {
        // Snapping mouth with teeth
        K.add(rig.body, K.G.sphere(0.16, 8, 6), gum, [Math.cos(ang) * r, y, Math.sin(ang) * r]);
        K.add(rig.body, K.G.cone(0.035, 0.10, 4), white, [Math.cos(ang) * (r + 0.11), y + 0.06, Math.sin(ang) * (r + 0.11)]);
      }
    }
    rig.head = rig.body;
    return K.finalize(rig, "Medium");
  };

  // 145: Githyanki Warrior — lean yellow-green astral raider in ornate red-brass armor with glowing psychic greatsword
  M["Githyanki Warrior"] = (K) => K.buildHumanoid({
    name: "Githyanki Warrior", size: "Medium", skinColor: 0xa4a65c, armorColor: 0x7c2224, armorMetal: 0.65,
    clothColor: 0x3a1418, accentColor: 0xdca83c, eyeColor: 0xffee55, ears: "pointed", hairColor: 0x261816,
    pauldrons: true, rightWeapon: "greatsword", weaponColor: 0xc898ff, weaponGlow: 0x8833dd, width: 0.90, heightMul: 1.08
  });

  // 146: Githyanki Knight — elite crested astral plate paladin with radiant silver greatsword & flowing crimson cape
  M["Githyanki Knight"] = (K) => K.buildHumanoid({
    name: "Githyanki Knight", size: "Medium", helm: "knight", helmColor: 0x8e2428, plumeColor: 0xecc044,
    skinColor: 0xa0a256, armorColor: 0x8c2428, armorMetal: 0.82, clothColor: 0x521218, accentColor: 0xefd060,
    eyeColor: 0x99eeff, cape: true, pauldrons: true, spikedPauldrons: true,
    rightWeapon: "greatsword", weaponColor: 0xe6f2ff, weaponGlow: 0x66ccff, weaponScale: 1.15, width: 1.02, heightMul: 1.12
  });

  // 147: Githyanki Dracomancer — dragon-crowned astral spell-commander with red dragonscale mantle & flaming rune staff
  M["Githyanki Dracomancer"] = (K) => K.buildHumanoid({
    name: "Githyanki Dracomancer", size: "Medium", helm: "horned", helmColor: 0x9c1e18, hornColor: 0xe8b43c,
    skinColor: 0x9c9e52, armorColor: 0x7a1814, armorMetal: 0.72, clothColor: 0x3c0e10, accentColor: 0xff8822,
    eyeColor: 0xffcc22, lowerBody: "robe", cape: true, collar: true, pauldrons: true,
    rightWeapon: "staff", weaponColor: 0xff5518, weaponGlow: 0xff3300, leftWeapon: "orb", leftWeaponColor: 0xff8822, leftWeaponGlow: 0xff4400,
    width: 1.02, heightMul: 1.14
  });

  // 148: Githzerai Monk — ascetic limbo martial artist in saffron-ochre wrapped robes with psychic glowing fists
  M["Githzerai Monk"] = (K) => K.buildHumanoid({
    name: "Githzerai Monk", size: "Medium", skinColor: 0x9c9e58, armorColor: 0x9a6e2e, armorMetal: 0.05,
    clothColor: 0x5c3e1a, accentColor: 0x88ccff, eyeColor: 0x88eeff, ears: "pointed", bareArms: true,
    width: 0.86, heightMul: 1.06, leftArmPose: [-0.8], rightArmPose: [-1.05]
  });

  // 149: Githzerai Zerth — levitating hooded psionic master surrounded by floating crystalline focus shards
  M["Githzerai Zerth"] = (K) => K.buildHumanoid({
    name: "Githzerai Zerth", size: "Medium", helm: "hood", helmColor: 0x5c4220, skinColor: 0x989a52,
    armorColor: 0x6e4e24, clothColor: 0x3c2c16, accentColor: 0x66ccff, eyeColor: 0x66e8ff,
    lowerBody: "robe", cape: true, floating: true, flyHeight: 0.32, width: 0.90, heightMul: 1.08,
    extraFn: (rig, torso) => {
      const psi = K.mat(0x66ccff, { emissive: 0x3399ff, emissiveIntensity: 1.0 });
      for (let i = 0; i < 4; i++) {
        const ang = (i / 4) * Math.PI * 2;
        K.add(torso, K.G.oct(0.09, 0), psi, [Math.cos(ang) * 0.65, 0.85, Math.sin(ang) * 0.65]);
      }
    }
  });

  // 150: Githzerai Psion — transcendent grandmaster floating in lotus-aura rings with blazing psychic third eye
  M["Githzerai Psion"] = (K) => K.buildHumanoid({
    name: "Githzerai Psion", size: "Medium", skinColor: 0x989c56, armorColor: 0x42305c, clothColor: 0x2c1e44,
    accentColor: 0xd066ff, eyeColor: 0xff88ff, ears: "pointed", lowerBody: "robe", collar: true,
    floating: true, flyHeight: 0.52, leftWeapon: "orb", leftWeaponColor: 0xcc66ff, leftWeaponGlow: 0x9922ff,
    rightWeapon: "orb", weaponColor: 0x66ccff, weaponGlow: 0x3388ff, width: 0.92, heightMul: 1.12,
    extraFn: (rig, torso) => {
      K.add(torso, K.G.torus(0.72, 0.03, 6, 20), K.mat(0xdd77ff, { emissive: 0xaa33ff, emissiveIntensity: 1.0 }), [0, 0.75, -0.18]);
    }
  });

  // 151: Glabrezu — ICONIC 4-armed abyssal giant demon: 2 massive crab pincers + 2 smaller spellcasting arms + dog-snout horns!
  M["Glabrezu"] = (K) => K.buildHumanoid({
    name: "Glabrezu", size: "Large", headType: "beast", hornStyle: "bull", hornLen: 0.95, hornColor: 0x22181c, snoutLen: 0.72,
    skinColor: 0x6e2c3a, armorColor: 0x58202c, clothColor: 0x32141c, accentColor: 0xd8a848, eyeColor: 0xffcc22,
    bareArms: true, armEnd: "pincer", armLenMul: 1.24, extraArmPairs: 1, extraArmEnd: "claw",
    footEnd: "hoof", digitigrade: true, width: 1.38, heightMul: 1.16
  });

  // 152: Gladiator — bronze-crested arena champion with plumed murmillo helm, spear & heavy round shield
  M["Gladiator"] = (K) => K.buildHumanoid({
    name: "Gladiator", size: "Medium", helm: "knight", helmColor: 0xb88c38, helmMetal: 0.85, plumeColor: 0xb8221c,
    skinColor: 0xc29270, armorColor: 0xa47c32, armorMetal: 0.75, clothColor: 0x7c1e1a, accentColor: 0xd8b048,
    eyeColor: 0x2a1c14, bareArms: true, pauldrons: true, rightWeapon: "spear", leftWeapon: "shield", leftWeaponColor: 0xb08434,
    width: 1.14, heightMul: 1.06
  });

  // 153: Gnoll Warrior — hyena-headed hunchbacked marauder with spotted fur, bone pauldrons & spear/bow
  M["Gnoll Warrior"] = (K) => K.buildHumanoid({
    name: "Gnoll Warrior", size: "Medium", headType: "beast", hornStyle: "ears", snoutLen: 0.75,
    skinColor: 0x9c7c4e, armorColor: 0x5c422c, clothColor: 0x422e1e, accentColor: 0xd8ccb4, eyeColor: 0xffaa22,
    hunch: 0.24, digitigrade: true, footEnd: "paw", bareArms: true, rightWeapon: "spear", leftWeapon: "shield", leftWeaponColor: 0x5c4028,
    tail: true, tailTip: "none", width: 1.04, heightMul: 1.04
  });

  // 154: Gnoll Pack Lord — large scarred alpha hyena-fiend with spiked trophy collar, bone whip & bow
  M["Gnoll Pack Lord"] = (K) => K.buildHumanoid({
    name: "Gnoll Pack Lord", size: "Medium", headType: "beast", hornStyle: "mane", snoutLen: 0.78,
    skinColor: 0x7c5c38, armorColor: 0x463020, clothColor: 0x6e1e1a, accentColor: 0xe6dac2, eyeColor: 0xff6618,
    hunch: 0.22, digitigrade: true, footEnd: "paw", pauldrons: true, spikedPauldrons: true,
    rightWeapon: "whip", weaponColor: 0xc8b89a, leftWeapon: "bow", tail: true, width: 1.16, heightMul: 1.12
  });

  // 155: Gnoll Fang of Yeenoghu — blood-crazed abyssal hyena zealot with triple-headed flail & glowing demon eyes
  M["Gnoll Fang of Yeenoghu"] = (K) => K.buildHumanoid({
    name: "Gnoll Fang of Yeenoghu", size: "Medium", headType: "beast", hornStyle: "mane", snoutLen: 0.80,
    skinColor: 0x5c362c, armorColor: 0x3a1c1a, clothColor: 0x7a1414, accentColor: 0xff4422, eyeColor: 0xff2218,
    hunch: 0.28, digitigrade: true, footEnd: "claw", armEnd: "claw", bareArms: true,
    rightWeapon: "flail", weaponColor: 0xd8c8a8, tail: true, tailSpines: true, width: 1.18, heightMul: 1.14
  });

  // 156: Gnoll Demoniac — towering horned abyssal hyena horror dripping dark ichor with barbed claws & flaming spine
  M["Gnoll Demoniac"] = (K) => K.buildHumanoid({
    name: "Gnoll Demoniac", size: "Medium", headType: "beast", hornStyle: "bull", hornLen: 0.85, snoutLen: 0.82,
    skinColor: 0x421e24, skinEmissive: 0x330810, armorColor: 0x261218, clothColor: 0x5c1018, accentColor: 0xff4433,
    eyeColor: 0xffdd22, hunch: 0.30, digitigrade: true, footEnd: "claw", armEnd: "claw", bareArms: true,
    tail: true, tailSpines: true, tailTip: "spikes", width: 1.24, heightMul: 1.18
  });

  // 157: Goblin Minion — scrawny crouched green-skinned runt with big pointy ears & crude shank dagger
  M["Goblin Minion"] = (K) => K.buildHumanoid({
    name: "Goblin Minion", size: "Small", skinColor: 0x5c8442, armorColor: 0x624e36, clothColor: 0x483826,
    accentColor: 0x8c7858, eyeColor: 0xffee22, ears: "pointed", hunch: 0.22, rightWeapon: "dagger", width: 0.84, heightMul: 0.78
  });

  // 158: Goblin Warrior — scrappy armored goblin raider with leather cap, scimitar & wooden buckler
  M["Goblin Warrior"] = (K) => K.buildHumanoid({
    name: "Goblin Warrior", size: "Small", helm: "bandana", helmColor: 0x6c281c, skinColor: 0x587e3e,
    armorColor: 0x58422c, clothColor: 0x463424, accentColor: 0x9a8868, eyeColor: 0xffcc22, ears: "pointed",
    rightWeapon: "scimitar", leftWeapon: "shield", leftWeaponColor: 0x684828, width: 0.90, heightMul: 0.84
  });

  // 159: Goblin Boss — swaggering crowned goblin chieftain in scrap iron pauldrons with trophy cape & curved blade
  M["Goblin Boss"] = (K) => K.buildHumanoid({
    name: "Goblin Boss", size: "Small", helm: "crown", helmColor: 0xd8a838, skinColor: 0x4e7436,
    armorColor: 0x5c544c, armorMetal: 0.55, clothColor: 0x7c1c18, accentColor: 0xd8a838, eyeColor: 0xff8818,
    ears: "pointed", cape: true, pauldrons: true, spikedPauldrons: true,
    rightWeapon: "scimitar", leftWeapon: "shield", leftWeaponColor: 0x7a1c18, width: 1.02, heightMul: 0.92
  });

  // 160: Goblin Hexer — witchy hooded goblin shaman with oversized skull-topped hex staff & glowing curse orb
  M["Goblin Hexer"] = (K) => K.buildHumanoid({
    name: "Goblin Hexer", size: "Small", helm: "wizardHat", helmColor: 0x3a244c, skinColor: 0x567c44,
    armorColor: 0x3a2648, clothColor: 0x4a2a5e, accentColor: 0xcc66ff, eyeColor: 0xdd66ff, ears: "pointed",
    lowerBody: "robe", rightWeapon: "staff", weaponColor: 0xcc55ff, weaponGlow: 0x9922ee,
    leftWeapon: "orb", leftWeaponColor: 0x77ff44, leftWeaponGlow: 0x44cc22, width: 0.90, heightMul: 0.86
  });

  // 161-164: GOLD DRAGONS (Regal gleaming gold metallic scales, flowing drooping cheek barbels, molten amber eyes!)
  M["Gold Dragon Wyrmling"] = (K) => K.buildDragon({
    name: "Gold Dragon Wyrmling", size: "Medium", age: "wyrmling", metallic: true,
    color: 0xe0b232, bellyColor: 0xf6dc7c, accentColor: 0xffdf66, hornColor: 0xb88218, wingColor: 0xd8a428, eyeColor: 0xffa812,
    hornStyle: "whiskers", hornLen: 0.78, neckMul: 1.15, spineCount: 5
  });
  M["Young Gold Dragon"] = (K) => K.buildDragon({
    name: "Young Gold Dragon", size: "Large", age: "young", metallic: true,
    color: 0xd8a828, bellyColor: 0xf2d470, accentColor: 0xffd855, hornColor: 0xa87412, wingColor: 0xce9a20, eyeColor: 0xffa812,
    hornStyle: "whiskers", hornLen: 0.98, neckMul: 1.22, spineCount: 6, tailMul: 1.12
  });
  M["Adult Gold Dragon"] = (K) => K.buildDragon({
    name: "Adult Gold Dragon", size: "Huge", age: "adult", metallic: true,
    color: 0xd09e20, bellyColor: 0xeec860, accentColor: 0xffd244, hornColor: 0x98660c, wingColor: 0xc49018, eyeColor: 0xffaa14,
    hornStyle: "whiskers", hornLen: 1.22, neckMul: 1.28, spineCount: 8, tailMul: 1.18, tailTip: "fin"
  });
  M["Ancient Gold Dragon"] = (K) => K.buildDragon({
    name: "Ancient Gold Dragon", size: "Gargantuan", age: "ancient", metallic: true,
    color: 0xc89418, bellyColor: 0xebbc50, accentColor: 0xffe466, hornColor: 0x865608, wingColor: 0xba8414, eyeColor: 0xffb018,
    hornStyle: "whiskers", hornLen: 1.48, neckMul: 1.34, spineCount: 10, chinSpikes: true, tailMul: 1.24, tailTip: "fin"
  });

  // 165: Gorgon — ICONIC iron-plated mechanical bull with proportioned curved steel horns & green petrifying vapor vents
  M["Gorgon"] = (K) => K.buildQuadruped({
    name: "Gorgon", size: "Large", skinColor: 0x5c646e, accentColor: 0x3a4048, eyeColor: 0x66ff44,
    rough: 0.30, metal: 0.88, accentMetal: 0.9, width: 1.32, length: 1.78, legLen: 0.88, footEnd: "hoof",
    armorPlates: true, hornStyle: "bull", hornLen: 0.56, hornColor: 0xaeb6c0, snoutLen: 0.62, tailSegs: 4, tailTip: "club"
  });

  // 166: Brazen Gorgon — furnace-heated burnished bronze bull construct with glowing molten seams & proportioned fiery horns
  M["Brazen Gorgon"] = (K) => K.buildQuadruped({
    name: "Brazen Gorgon", size: "Large", skinColor: 0xb47434, accentColor: 0x7c481c, eyeColor: 0xffaa22,
    emissive: 0x551804, rough: 0.28, metal: 0.88, width: 1.38, length: 1.85, legLen: 0.90, footEnd: "hoof",
    armorPlates: true, hornStyle: "bull", hornLen: 0.64, hornColor: 0xff7722, snoutLen: 0.66, tailSegs: 4, tailTip: "flame"
  });

  // 167: Goristro — colossal minotaur-like siege-engine abyssal demon with gigantic curved bull horns & massive hooves
  M["Goristro"] = (K) => K.buildHumanoid({
    name: "Goristro", size: "Huge", headType: "beast", hornStyle: "bull", hornLen: 1.65, hornColor: 0x221814, snoutLen: 0.68,
    skinColor: 0x5a2a24, armorColor: 0x3c1c18, clothColor: 0x281412, accentColor: 0x9c8a74, eyeColor: 0xff3318,
    hunch: 0.25, bareArms: true, footEnd: "hoof", digitigrade: true, pauldrons: true,
    tail: true, tailTip: "spade", width: 1.54, heightMul: 1.24
  });

  // 168: Gray Ooze — undulating stone-gray corrosive ooze puddle with bubbling blisters & curving pseudopods
  M["Gray Ooze"] = (K) => {
    const rig = K.createRig("Gray Ooze");
    const ooze = K.mat(0x6c7278, { rough: 0.22, metal: 0.24, tex: 'stone', bumpScale: 0.022, transparent: true, opacity: 0.86 });
    const sheen = K.mat(0x9aa4ae, { rough: 0.10, metal: 0.36, tex: 'none' });
    const mound = K.lathe([[1.02, 0], [0.92, 0.14], [0.74, 0.34], [0.46, 0.56], [0.01, 0.64]], 11, { pleats: 5, pleatAmp: 0.14 });
    K.add(rig.body, mound, ooze);
    for (let i = 0; i < 4; i++) {
      const a = (i / 4) * Math.PI * 2;
      K.add(rig.body, K.G.sphere(0.11, 6, 5), sheen, [Math.cos(a) * 0.52, 0.26, Math.sin(a) * 0.52]);
    }
    const p = K.makeCurvedTentacle([[0, 0, 0], [0.16, 0.38, 0.26], [0.06, 0.72, 0.58]], 0.16, 0.05, ooze, { name: 'goPod' });
    p.position.set(0, 0.36, 0.38); rig.body.add(p); rig.tentacles.push(p);
    return K.finalize(rig, "Medium");
  };

  // 169: Psychic Gray Ooze — shimmering silver-violet acidic ooze with glowing psychic brain-core & floating rings
  M["Psychic Gray Ooze"] = (K) => {
    const rig = K.createRig("Psychic Gray Ooze");
    const ooze = K.mat(0x78748a, { rough: 0.15, metal: 0.3, transparent: true, opacity: 0.72 });
    const psi = K.mat(0xdd55ff, { emissive: 0xbb22ee, emissiveIntensity: 1.1 });
    K.add(rig.body, K.G.sphere(0.95, 12, 8), ooze, [0, 0.38, 0], null, [1.28, 0.48, 1.22]);
    K.add(rig.body, K.G.ico(0.32, 1), psi, [0, 0.45, 0]);
    K.add(rig.body, K.G.torus(0.85, 0.03, 6, 18), psi, [0, 0.72, 0], [Math.PI / 2, 0, 0]);
    for (const sx of [-1, 1]) {
      const p = K.makeChain(4, 0.16, 0.05, 0.25, ooze, { dir: [sx * 0.45, 0.55, 0.65], tip: 'eye', tipMat: psi, name: 'pgoPod_' + sx });
      p.position.set(sx * 0.4, 0.42, 0.38); rig.body.add(p); rig.tentacles.push(p);
    }
    return K.finalize(rig, "Medium");
  };

  // 170-173: GREEN DRAGONS (Emerald forest scales, iconic tall curved shark-fin head crest, long sinuous neck!)
  M["Green Dragon Wyrmling"] = (K) => K.buildDragon({
    name: "Green Dragon Wyrmling", size: "Medium", age: "wyrmling",
    color: 0x266e38, bellyColor: 0x82b472, accentColor: 0x4ca848, hornColor: 0x1a4626, wingColor: 0x327e42, eyeColor: 0xccff22,
    hornStyle: "finCrest", hornLen: 0.78, neckMul: 1.18, spineCount: 5
  });
  M["Young Green Dragon"] = (K) => K.buildDragon({
    name: "Young Green Dragon", size: "Large", age: "young",
    color: 0x206230, bellyColor: 0x78aa68, accentColor: 0x469e40, hornColor: 0x163c20, wingColor: 0x2a723a, eyeColor: 0xbbff22,
    hornStyle: "finCrest", hornLen: 0.96, neckMul: 1.25, spineCount: 6, lenMul: 1.08
  });
  M["Adult Green Dragon"] = (K) => K.buildDragon({
    name: "Adult Green Dragon", size: "Huge", age: "adult",
    color: 0x1a5628, bellyColor: 0x6ea05e, accentColor: 0x3e9638, hornColor: 0x12321a, wingColor: 0x226632, eyeColor: 0xaaff22,
    hornStyle: "finCrest", hornLen: 1.18, neckMul: 1.32, spineCount: 8, lenMul: 1.14, tailTip: "fin"
  });
  M["Ancient Green Dragon"] = (K) => K.buildDragon({
    name: "Ancient Green Dragon", size: "Gargantuan", age: "ancient",
    color: 0x144a22, bellyColor: 0x629454, accentColor: 0x52c444, hornColor: 0x0e2814, wingColor: 0x1c582a, eyeColor: 0xddff44,
    hornStyle: "finCrest", hornLen: 1.42, neckMul: 1.38, spineCount: 10, lenMul: 1.20, chinSpikes: true, tailTip: "fin"
  });

  // 174: Green Hag — hunched mossy-skinned bog crone with tangled seaweed hair, hooked nose & gnarled claws
  M["Green Hag"] = (K) => K.buildHumanoid({
    name: "Green Hag", size: "Medium", skinColor: 0x58784c, armorColor: 0x34462c, clothColor: 0x283622,
    accentColor: 0x82b852, eyeColor: 0xffee33, hairColor: 0x22321c, lowerBody: "robe", hunch: 0.30,
    armEnd: "claw", armLenMul: 1.15, width: 0.94, heightMul: 0.98
  });

  // 175: Grell — ICONIC deeply wrinkled sculpted brain-aberration with curved hooked eagle beak & 10 trailing barbed tentacles
  M["Grell"] = (K) => {
    const rig = K.createRig("Grell");
    const brain = K.mat(0xd8a69a, { rough: 0.42 });
    const fold = K.mat(0xb47870, { rough: 0.48 });
    const beakM = K.mat(0x241e24, { rough: 0.28, metal: 0.22 });
    rig.floating = true; rig.flyHeight = 0.80;
    K.add(rig.body, K.G.brainLobe(0.68), brain, [-0.15, 1.06, 0], null, [0.95, 0.88, 1.18]);
    K.add(rig.body, K.G.brainLobe(0.68), fold, [0.15, 1.06, 0], [0, Math.PI, 0], [0.95, 0.88, 1.18]);
    const head = K.grp('head'); head.position.set(0, 0.88, 0.66);
    K.add(head, K.taperTube([[0, 0.06, 0], [0, 0.02, 0.34], [0, -0.18, 0.56]], 0.20, 0.02, 8, 10), beakM);
    const jaw = K.grp('jaw'); jaw.position.set(0, -0.10, 0.08);
    K.add(jaw, K.G.cone(0.12, 0.34, 7), beakM, [0, -0.02, 0.14], [1.55, 0, 0]);
    head.add(jaw); rig.body.add(head); rig.head = head; rig.jaw = jaw;
    for (let i = 0; i < 10; i++) {
      const ang = (i / 10) * Math.PI * 2;
      const ca = Math.cos(ang), sa = Math.sin(ang);
      const pts = [
        [0, 0, 0],
        [ca * 0.18, -0.34, sa * 0.18],
        [ca * 0.44, -0.74, sa * 0.44],
        [ca * 0.28, -1.12, sa * 0.34 + 0.12]
      ];
      const tn = K.makeCurvedTentacle(pts, 0.064, 0.018, brain, { rings: 4, tip: 'stinger', tipMat: beakM, name: 'grellTent_' + i });
      tn.position.set(ca * 0.40, 0.68, sa * 0.40);
      rig.body.add(tn); rig.tentacles.push(tn);
    }
    return K.finalize(rig, "Medium");
  };

  // 176: Grick — sinuous worm-like cave ambush predator with 4 splayed beak-ringing tentacles
  M["Grick"] = (K) => {
    const rig = K.createRig("Grick");
    const skin = K.mat(0x525866, { rough: 0.62 });
    const under = K.mat(0x88848c, { rough: 0.7 });
    const beakM = K.mat(0x201c22, { rough: 0.35 });
    const bodyChain = K.makeChain(7, 0.36, 0.06, 0.38, skin, { dir: [0, -0.14, -1], curveY: 0.22, name: 'tail' });
    bodyChain.position.set(0, 0.95, 0.25);
    rig.body.add(bodyChain); rig.tail = bodyChain;
    const head = K.grp('head'); head.position.set(0, 1.05, 0.55);
    K.add(head, K.G.sphere(0.36, 9, 7), skin, [0, 0, 0]);
    K.add(head, K.G.cone(0.18, 0.42, 6), beakM, [0, 0, 0.38], [Math.PI / 2, 0, 0]);
    for (let i = 0; i < 4; i++) {
      const ang = (i / 4) * Math.PI * 2 + Math.PI / 4;
      const tn = K.makeChain(4, 0.075, 0.02, 0.24, under, { dir: [Math.cos(ang) * 0.65, Math.sin(ang) * 0.65, 0.72], tip: 'stinger', tipMat: beakM, name: 'grickTent_' + i });
      tn.position.set(Math.cos(ang) * 0.24, Math.sin(ang) * 0.24, 0.28);
      head.add(tn); rig.tentacles.push(tn);
    }
    rig.body.add(head); rig.head = head;
    return K.finalize(rig, "Medium");
  };

  // 177: Grick Ancient — massive armored dark-crimson alpha grick with spiked ridge plates & 6 barbed tentacles
  M["Grick Ancient"] = (K) => {
    const rig = K.createRig("Grick Ancient");
    const skin = K.mat(0x4c2432, { rough: 0.48 });
    const plate = K.mat(0x2c1420, { rough: 0.38, metal: 0.2 });
    const beakM = K.mat(0xd8ccb4, { rough: 0.35 });
    const bodyChain = K.makeChain(8, 0.48, 0.08, 0.45, skin, { dir: [0, -0.14, -1], curveY: 0.20, spines: true, spineMat: plate, name: 'tail' });
    bodyChain.position.set(0, 1.25, 0.35);
    rig.body.add(bodyChain); rig.tail = bodyChain;
    const head = K.grp('head'); head.position.set(0, 1.38, 0.72);
    K.add(head, K.G.sphere(0.48, 10, 8), plate, [0, 0, 0]);
    K.add(head, K.G.cone(0.24, 0.56, 6), beakM, [0, 0, 0.48], [Math.PI / 2, 0, 0]);
    for (let i = 0; i < 6; i++) {
      const ang = (i / 6) * Math.PI * 2;
      const tn = K.makeChain(5, 0.09, 0.025, 0.28, skin, { dir: [Math.cos(ang) * 0.68, Math.sin(ang) * 0.68, 0.72], tip: 'stinger', tipMat: beakM, name: 'gaTent_' + i });
      tn.position.set(Math.cos(ang) * 0.32, Math.sin(ang) * 0.32, 0.36);
      head.add(tn); rig.tentacles.push(tn);
    }
    rig.body.add(head); rig.head = head;
    return K.finalize(rig, "Large");
  };

  // 178: Griffon — noble golden-lion & giant-eagle hybrid with feathered eagle head, massive wings & lion tail
  M["Griffon"] = (K) => K.buildQuadruped({
    name: "Griffon", size: "Large", headType: "beak", earTufts: true,
    skinColor: 0xc29248, accentColor: 0xf2e4c4, eyeColor: 0xffcc22,
    width: 1.04, length: 1.68, legLen: 0.92, footEnd: "claw",
    wings: "feathered", wingSpan: 2.65, wingColor: 0x8a5e32, tailSegs: 5, tailTip: "flame"
  });

  // 179: Grimlock — eyeless gray-skinned Underdark savage with smooth blind face, jagged teeth & spiked bone club
  M["Grimlock"] = (K) => K.buildHumanoid({
    name: "Grimlock", size: "Medium", faceless: true, skinColor: 0x767a7e, armorColor: 0x5c5448,
    clothColor: 0x423a32, accentColor: 0xd0c6b2, hunch: 0.26, bareArms: true, tusks: true,
    rightWeapon: "club", weaponColor: 0xc8bea8, width: 1.06, heightMul: 0.96
  });

  // 180: Guardian Naga — majestic radiant emerald-and-gold giant cobra with humanoid-crowned noble serpent head
  M["Guardian Naga"] = (K) => {
    const rig = K.createRig("Guardian Naga");
    const scale = K.mat(0x288456, { rough: 0.38, metal: 0.28 });
    const gold = K.mat(0xecc448, { rough: 0.28, metal: 0.78 });
    const eyeM = K.mat(0xfff488, { emissive: 0xffdd33, emissiveIntensity: 1.0 });
    for (let i = 0; i < 6; i++) {
      const ang = i * 0.8;
      K.add(rig.body, K.G.sphere(0.36 - i * 0.02, 10, 8), scale, [Math.cos(ang) * 0.58, 0.34 + i * 0.14, Math.sin(ang) * 0.58]);
    }
    const neck = K.grp('neck'); neck.position.set(0, 1.15, 0.25);
    K.add(neck, K.G.cyl(0.24, 0.32, 1.15, 9), scale, [0, 0.52, 0.12], [0.18, 0, 0]);
    // Flared cobra hood with gold trim
    K.add(neck, K.G.sphere(0.56, 10, 8), gold, [0, 0.92, 0.05], null, [1.25, 1.1, 0.25]);
    const { head, jaw } = K.makeHumanoidHead({ scale: 0.95, skinMat: scale, accentMat: gold, eyeMat: eyeM, helm: 'crown' });
    head.position.set(0, 1.12, 0.26);
    neck.add(head); rig.body.add(neck); rig.neck = neck; rig.head = head; rig.jaw = jaw;
    const tail = K.makeChain(6, 0.24, 0.05, 0.36, scale, { dir: [0, 0, -1], spines: true, spineMat: gold, name: 'tail' });
    tail.position.set(0, 0.32, -0.58); rig.body.add(tail); rig.tail = tail;
    return K.finalize(rig, "Large");
  };

  // 181: Guard — watchman in steel kettle-helm, chain shirt, blue tabard, spear & round shield
  M["Guard"] = (K) => K.buildHumanoid({
    name: "Guard", size: "Medium", helm: "knight", helmColor: 0x868e98, helmMetal: 0.78,
    skinColor: 0xcca486, armorColor: 0x76808c, armorMetal: 0.65, clothColor: 0x264672, accentColor: 0xc29e44,
    eyeColor: 0x2a2018, rightWeapon: "spear", leftWeapon: "shield", leftWeaponColor: 0x264672, width: 1.0, heightMul: 1.0
  });

  // 182: Guard Captain — veteran officer with plumed steel helm, breastplate, crimson cloak, longsword & kite shield
  M["Guard Captain"] = (K) => K.buildHumanoid({
    name: "Guard Captain", size: "Medium", helm: "knight", helmColor: 0x9aa4b0, helmMetal: 0.85, plumeColor: 0xa82020,
    skinColor: 0xc89e80, armorColor: 0x88929e, armorMetal: 0.82, clothColor: 0x821e20, accentColor: 0xe0b442,
    eyeColor: 0x241c16, cape: true, pauldrons: true, rightWeapon: "longsword", leftWeapon: "shield", leftWeaponColor: 0x821e20,
    width: 1.08, heightMul: 1.06
  });

  // 183: Half-Dragon — towering draconic-headed scaly champion in gilded warplate with dragon tail & blazing greatsword
  M["Half-Dragon"] = (K) => K.buildHumanoid({
    name: "Half-Dragon", size: "Medium", headType: "beast", hornStyle: "swept", hornLen: 0.92, hornColor: 0x221614, snoutLen: 0.80,
    skinColor: 0x9c241c, armorColor: 0x36343c, armorMetal: 0.82, clothColor: 0x621614, accentColor: 0xe0b038,
    eyeColor: 0xffcc22, pauldrons: true, spikedPauldrons: true, cape: true,
    rightWeapon: "greatsword", weaponColor: 0xff7733, weaponGlow: 0xdd3300,
    tail: true, tailSpines: true, tailTip: "spade", width: 1.18, heightMul: 1.12
  });

})(window);
