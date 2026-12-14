/* ============================================================================
   Procedural 3D Monster Models: C – D (49 Monsters, #066–#114)
   Every monster has its own individually specified silhouette & anatomy.
   ============================================================================ */
(function (global) {
  'use strict';
  const M = global.MONSTER_MODELS = global.MONSTER_MODELS || {};

  // 066: Cambion — sleek crimson-skinned half-fiend in spiked plate with bat wings, curved horns & flaming spear
  M["Cambion"] = (K) => K.buildHumanoid({
    name: "Cambion", size: "Medium", skinColor: 0xa62e2a, armorColor: 0x262028, armorMetal: 0.78,
    clothColor: 0x5c1418, accentColor: 0xd4a43c, eyeColor: 0xffaa22, horns: true, hornScale: 1.05,
    pauldrons: true, wings: "bat", wingSpan: 2.05, wingColor: 0x5c181a, wingBoneColor: 0x8a2220,
    rightWeapon: "spear", weaponColor: 0xff6622, weaponGlow: 0xff3300, tail: true, tailTip: "spade", width: 1.02, heightMul: 1.06
  });

  // 067: Carrion Crawler — multi-segmented pale-green centipede horror with 8 facial paralyzing tentacles
  M["Carrion Crawler"] = (K) => {
    const rig = K.createRig("Carrion Crawler");
    const hide = K.mat(0x6e824c, { rough: 0.58 });
    const plate = K.mat(0x4a5a32, { rough: 0.45 });
    const tentM = K.mat(0x98b468, { rough: 0.4 });
    const eyeM = K.mat(0xddff33, { emissive: 0xaaee11, emissiveIntensity: 0.85 });
    for (let i = 0; i < 6; i++) {
      const z = 1.0 - i * 0.45;
      K.add(rig.body, K.G.sphere(0.38 - i * 0.025, 9, 7), hide, [0, 0.45, z], null, [1.1, 0.82, 1.1]);
      K.add(rig.body, K.G.box(0.72 - i * 0.04, 0.14, 0.34), plate, [0, 0.72, z]);
      for (const sx of [-1, 1]) {
        const lg = K.makeLimb(0.42, 0.06, 0.035, plate, { end: 'claw', name: `ccLeg_${i}_${sx}` });
        lg.position.set(sx * 0.38, 0.38, z);
        rig.body.add(lg); rig.extraLegs.push(lg);
      }
    }
    const head = K.grp('head'); head.position.set(0, 0.65, 1.38);
    K.add(head, K.G.sphere(0.36, 9, 7), plate, [0, 0, 0]);
    K.add(head, K.G.sphere(0.07, 6, 5), eyeM, [-0.18, 0.12, 0.28]);
    K.add(head, K.G.sphere(0.07, 6, 5), eyeM, [0.18, 0.12, 0.28]);
    // 8 iconic paralyzing facial tentacles!
    for (let i = 0; i < 8; i++) {
      const ang = ((i - 3.5) / 4) * 1.1;
      const tn = K.makeChain(4, 0.042, 0.015, 0.22, tentM, { dir: [Math.sin(ang) * 0.55, -0.15 + (i % 2) * 0.2, 0.85], name: 'ccTent_' + i });
      tn.position.set(Math.sin(ang) * 0.22, -0.05, 0.28);
      head.add(tn); rig.tentacles.push(tn);
    }
    rig.body.add(head); rig.head = head;
    return K.finalize(rig, "Large");
  };

  // 068: Centaur Warden — armored emerald-cloaked fey centaur with stag-plumed helm & long glaive
  M["Centaur Warden"] = (K) => K.buildHumanoid({
    name: "Centaur Warden", size: "Large", lowerBody: "centaur", horseColor: 0x483222,
    skinColor: 0xc29874, armorColor: 0x3c6240, armorMetal: 0.45, clothColor: 0x26482c, accentColor: 0xd8b448,
    eyeColor: 0x88ffaa, helm: "horned", helmColor: 0x3c6240, hornColor: 0xd8b448, cape: true, pauldrons: true,
    rightWeapon: "glaive", leftWeapon: "bow", width: 1.08, heightMul: 1.05
  });

  // 069: Centaur Trooper — chestnut-coated warrior centaur with bronze breastplate, pike & shield
  M["Centaur Trooper"] = (K) => K.buildHumanoid({
    name: "Centaur Trooper", size: "Large", lowerBody: "centaur", horseColor: 0x8a522a,
    skinColor: 0xc89e78, armorColor: 0x8c6834, armorMetal: 0.65, clothColor: 0x7a2a1e, accentColor: 0xd2aa48,
    eyeColor: 0x38281c, hairColor: 0x422614, rightWeapon: "pike", leftWeapon: "shield", width: 1.02, heightMul: 1.0
  });

  // 070: Chain Devil — iron-shackled pale fiend wrapped in jagged hanging chains & spiked iron mask
  M["Chain Devil"] = (K) => K.buildHumanoid({
    name: "Chain Devil", size: "Medium", helm: "knight", helmColor: 0x32343a, helmMetal: 0.85,
    skinColor: 0x8a7e7a, armorColor: 0x2e2e34, armorMetal: 0.82, clothColor: 0x481a1a, accentColor: 0x8e96a0,
    eyeColor: 0xff3322, rightWeapon: "chains", leftWeapon: "chains", weaponColor: 0x7e8692, width: 1.04, heightMul: 1.08,
    extraFn: (rig, torso, ctx) => {
      // 4 animated hovering spiked chains sprouting from back
      const chM = K.mat(0x6e7682, { metal: 0.88, rough: 0.3 });
      for (let i = 0; i < 4; i++) {
        const sx = i < 2 ? -1 : 1;
        const ch = K.makeChain(5, 0.05, 0.04, 0.26, chM, { dir: [sx * 0.65, 0.25 - (i % 2) * 0.35, 0.45], rings: true, tip: 'stinger', name: 'chain_' + i });
        ch.position.set(sx * 0.30, 0.48 + (i % 2) * 0.2, -0.18);
        torso.add(ch); rig.tentacles.push(ch);
      }
    }
  });

  // 071: Chasme — grotesque flying mosquito-demon with long needle proboscis & buzzed translucent insect wings
  M["Chasme"] = (K) => K.buildHumanoid({
    name: "Chasme", size: "Large", skinColor: 0x5c363e, armorColor: 0x3a2028, clothColor: 0x28161c,
    accentColor: 0x883848, eyeColor: 0xff2244, hunch: 0.32, armEnd: "claw", footEnd: "claw", digitigrade: true,
    wings: "insect", wingSpan: 2.35, wingColor: 0xaab49c, floating: true, flyHeight: 0.65, width: 0.88, heightMul: 1.08,
    extraFn: (rig, torso, ctx) => {
      // Long needle-like blood proboscis & bulbous insect abdomen
      K.add(rig.head, K.G.cone(0.06, 0.88, 6), K.mat(0x221014, { rough: 0.3 }), [0, -0.08, 0.56], [1.65, 0, 0]);
      K.add(torso, K.G.sphere(0.45, 9, 7), ctx.armor, [0, 0.15, -0.52], [0.4, 0, 0], [0.85, 0.8, 1.45]);
    }
  });

  // 072: Chimera — ICONIC three-headed winged beast: lion head, horned goat head & fire-breathing dragon head!
  M["Chimera"] = (K) => K.buildQuadruped({
    name: "Chimera", size: "Large", skinColor: 0xa6743c, accentColor: 0x7c241c, eyeColor: 0xffaa22,
    width: 1.15, length: 1.75, legLen: 0.92, footEnd: "paw", wings: "dragon", wingSpan: 2.55, wingColor: 0x6e2018,
    headCount: 3, headHorns: ["mane", "ram", "swept"], secondHeadColor: 0x5c544c,
    tailSegs: 5, tailTip: "spade",
    extraFn: (rig) => {
      // Make the 3rd head (rightmost) distinctly draconic red!
      if (rig.extraHeads[1]) {
        const drakeM = K.mat(0x9a2018, { rough: 0.5 });
        rig.extraHeads[1].traverse(o => { if (o.isMesh && o.geometry.type === 'BoxGeometry') o.material = drakeM; });
      }
    }
  });

  // 073: Chuul — hulking crustacean aberration with giant lobster pincers, armored carapace & mouth tentacles
  M["Chuul"] = (K) => K.buildHumanoid({
    name: "Chuul", size: "Large", skinColor: 0x7a4c2a, skinRough: 0.38, armorColor: 0x5c361e, armorMetal: 0.25,
    clothColor: 0x422414, accentColor: 0xa86c3a, eyeColor: 0xddff22, armEnd: "pincer", armLenMul: 1.25,
    footEnd: "claw", hunch: 0.25, tail: true, tailSegs: 4, tailTip: "fin", width: 1.38, heightMul: 1.02,
    extraFn: (rig, torso, ctx) => {
      for (let i = -2; i <= 2; i++) {
        const tn = K.makeChain(3, 0.04, 0.015, 0.16, ctx.accent, { dir: [i * 0.2, -0.5, 0.8], name: 'chuulTent_' + i });
        tn.position.set(i * 0.06, -0.06, 0.22);
        rig.jaw.add(tn); rig.tentacles.push(tn);
      }
      K.add(torso, K.G.sphere(0.55, 10, 8), ctx.armor, [0, 0.45, -0.22], null, [1.2, 1.0, 0.75]);
    }
  });

  // 074: Clay Golem — thick monolithic sculpted terracotta-clay colossus with etched forehead rune & massive fists
  M["Clay Golem"] = (K) => K.buildHumanoid({
    name: "Clay Golem", size: "Large", skinColor: 0x9c6442, skinRough: 0.92, armorColor: 0x8a5436, armorRough: 0.92,
    clothColor: 0x6c4028, accentColor: 0xd4a450, eyeColor: 0xffcc44, bareArms: true, width: 1.48, heightMul: 1.06,
    extraFn: (rig, torso) => {
      K.add(rig.head, K.G.box(0.18, 0.18, 0.05), K.mat(0xffaa33, { emissive: 0xff7711, emissiveIntensity: 0.95 }), [0, 0.18, 0.29]);
    }
  });

  // 075: Cloaker — sculpted manta-cloak aberration with scalloped bat wings, ivory bone shoulder clasps & whip-stinger tail
  M["Cloaker"] = (K) => {
    const rig = K.createRig("Cloaker");
    const cloak = K.mat(0x201e2a, { rough: 0.70, doubleSided: true });
    const under = K.mat(0x583242, { rough: 0.62, doubleSided: true });
    const ivory = K.mat(0xeee4ce, { rough: 0.28 });
    const eyeM = K.mat(0xff2828, { emissive: 0xff1111, emissiveIntensity: 1.1 });
    rig.floating = true; rig.flyHeight = 0.68;
    const bodyLathe = K.lathe([[0.02, 0], [0.45, 0.32], [0.68, 0.85], [0.42, 1.32], [0.02, 1.48]], 16, { squashZ: 0.42 });
    K.add(rig.body, bodyLathe, cloak, [0, 0.28, 0]);
    const wL = K.makeWing('bat', 1.85, 1.15, cloak, under, -1);
    const wR = K.makeWing('bat', 1.85, 1.15, cloak, under, 1);
    wL.position.set(-0.34, 1.08, 0); wR.position.set(0.34, 1.08, 0);
    rig.body.add(wL, wR); rig.leftWing = wL; rig.rightWing = wR;
    const head = K.grp('head'); head.position.set(0, 1.16, 0.34);
    K.addDetailedEye(head, 0.085, eyeM, [-0.20, 0.12, 0.08], { slit: true });
    K.addDetailedEye(head, 0.085, eyeM, [0.20, 0.12, 0.08], { slit: true });
    // Sculpted curved ivory bone shoulder clasps!
    K.addCurvedHorn(head, 'bull', 0.42, 0.055, ivory, [-0.36, 0.24, 0.04], -1);
    K.addCurvedHorn(head, 'bull', 0.42, 0.055, ivory, [0.36, 0.24, 0.04], 1);
    const jaw = K.grp('jaw'); jaw.position.set(0, -0.18, 0.06);
    K.add(jaw, K.G.torus(0.24, 0.06, 7, 14, Math.PI), under, [0, -0.04, 0.08], [Math.PI / 2, 0, Math.PI]);
    head.add(jaw); rig.body.add(head); rig.head = head; rig.jaw = jaw;
    const tail = K.makeChain(6, 0.12, 0.025, 0.36, cloak, { dir: [0, -0.14, -1], tip: 'stinger', tipMat: ivory, name: 'tail' });
    tail.position.set(0, 0.48, -0.22); rig.body.add(tail); rig.tail = tail;
    return K.finalize(rig, "Large");
  };

  // 076: Cloud Giant — aristocratic silver-blue giant in gilded robes, floating cloud-shoulder aura & huge morningstar
  M["Cloud Giant"] = (K) => K.buildHumanoid({
    name: "Cloud Giant", size: "Huge", skinColor: 0x9cb4cc, armorColor: 0xdfe8f2, armorMetal: 0.35,
    clothColor: 0x426696, accentColor: 0xecc452, eyeColor: 0xffffff, hairColor: 0xecf4ff,
    helm: "crown", cape: true, pauldrons: true, rightWeapon: "morningstar", weaponColor: 0xd0e2f5, weaponGlow: 0x66aaff,
    width: 1.18, heightMul: 1.24
  });

  // 077: Cockatrice — fierce rooster-lizard hybrid with crimson comb, bat wings, scaled tail & sharp beak
  M["Cockatrice"] = (K) => K.buildQuadruped({
    name: "Cockatrice", size: "Small", headType: "beak", crest: true,
    skinColor: 0x7c6e46, accentColor: 0xc82822, eyeColor: 0xffcc22, width: 0.78, length: 1.05, legLen: 0.72,
    legPairs: 1, footEnd: "claw", wings: "bat", wingSpan: 1.55, wingColor: 0x5c4832, tailSegs: 5, tailTip: "spade"
  });

  // 078: Cockatrice Regent — crowned large feathered-drake cockatrice with ornate golden crest & barbed tail
  M["Cockatrice Regent"] = (K) => K.buildQuadruped({
    name: "Cockatrice Regent", size: "Large", headType: "beak", crest: true, earTufts: true,
    skinColor: 0x3b6852, accentColor: 0xe6b432, eyeColor: 0x88ff22, width: 1.02, length: 1.48, legLen: 0.96,
    legPairs: 1, footEnd: "claw", wings: "feathered", wingSpan: 2.35, wingColor: 0x9c2824, tailSegs: 6, tailSpines: true, tailTip: "spikes"
  });

  // 079: Colossus — towering bronze-and-marble mythic war titan with blazing radiant furnace chest & halo crown
  M["Colossus"] = (K) => K.buildHumanoid({
    name: "Colossus", size: "Gargantuan", helm: "crown", helmColor: 0xd8a840, helmMetal: 0.9,
    skinColor: 0xb68642, skinMetal: 0.85, skinRough: 0.28, armorColor: 0x8c622c, armorMetal: 0.88,
    clothColor: 0x7a1c18, accentColor: 0xffe478, eyeColor: 0xfff088, pauldrons: true, spikedPauldrons: true,
    width: 1.45, heightMul: 1.26,
    extraFn: (rig, torso) => {
      K.add(torso, K.G.oct(0.28, 1), K.mat(0xffea80, { emissive: 0xffbb22, emissiveIntensity: 1.3 }), [0, 0.42, 0.34]);
      K.add(torso, K.G.torus(0.75, 0.05, 6, 20), K.mat(0xffd252, { emissive: 0xffaa18, emissiveIntensity: 0.9 }), [0, 1.15, -0.20]);
    }
  });

  // 080: Commoner — simple peasant in rustic linen tunic carrying a wooden cudgel
  M["Commoner"] = (K) => K.buildHumanoid({
    name: "Commoner", size: "Medium", skinColor: 0xd2a888, armorColor: 0x8c7b64, armorMetal: 0, armorRough: 0.92,
    clothColor: 0x5c4c3a, accentColor: 0x6e5438, eyeColor: 0x2c2018, hairColor: 0x6b4c30,
    rightWeapon: "club", width: 0.92, heightMul: 0.96
  });

  // 081-084: COPPER DRAGONS (Metallic burnished copper with patina green cheek-frills & segmented horns)
  M["Copper Dragon Wyrmling"] = (K) => K.buildDragon({
    name: "Copper Dragon Wyrmling", size: "Medium", age: "wyrmling", metallic: true,
    color: 0xc46434, bellyColor: 0xe09c68, accentColor: 0x529c82, hornColor: 0x6a3418, wingColor: 0xb85e36, eyeColor: 0x66ffbb,
    hornStyle: "copperRidges", hornLen: 0.72, spineCount: 4
  });
  M["Young Copper Dragon"] = (K) => K.buildDragon({
    name: "Young Copper Dragon", size: "Large", age: "young", metallic: true,
    color: 0xba5c2c, bellyColor: 0xd8925e, accentColor: 0x48987c, hornColor: 0x5e2c14, wingColor: 0xae562e, eyeColor: 0x55ffaa,
    hornStyle: "copperRidges", hornLen: 0.92, spineCount: 6, lenMul: 1.06
  });
  M["Adult Copper Dragon"] = (K) => K.buildDragon({
    name: "Adult Copper Dragon", size: "Huge", age: "adult", metallic: true,
    color: 0xb05424, bellyColor: 0xd08854, accentColor: 0x429276, hornColor: 0x542610, wingColor: 0xa44e28, eyeColor: 0x44ff99,
    hornStyle: "copperRidges", hornLen: 1.14, spineCount: 7, lenMul: 1.12
  });
  M["Ancient Copper Dragon"] = (K) => K.buildDragon({
    name: "Ancient Copper Dragon", size: "Gargantuan", age: "ancient", metallic: true,
    color: 0xa44a1c, bellyColor: 0xc87e4a, accentColor: 0x3c9678, hornColor: 0x481e0c, wingColor: 0x984622, eyeColor: 0x88ffcc,
    hornStyle: "copperRidges", hornLen: 1.38, spineCount: 9, lenMul: 1.18, chinSpikes: true, tailTip: "spade"
  });

  // 085: Couatl — radiant feathered serpent with iridescent rainbow plumage wings & crested head
  M["Couatl"] = (K) => {
    const rig = K.createRig("Couatl");
    const scale = K.mat(0x28a088, { rough: 0.35, metal: 0.35 });
    const gold = K.mat(0xf2c642, { rough: 0.3, metal: 0.6, emissive: 0xaa7711, emissiveIntensity: 0.35 });
    const crimson = K.mat(0xd83c48, { rough: 0.5 });
    const eyeM = K.mat(0xfff488, { emissive: 0xffdd44, emissiveIntensity: 1.0 });
    rig.floating = true; rig.flyHeight = 0.72;
    const bodyChain = K.makeChain(8, 0.24, 0.05, 0.32, scale, { dir: [0, -0.18, -1], curveY: 0.25, spines: true, spineMat: gold, name: 'tail' });
    bodyChain.position.set(0, 1.15, 0.35);
    rig.body.add(bodyChain); rig.tail = bodyChain;
    const { head, jaw } = K.makeJawedHead({ scale: 0.62, skinMat: scale, accentMat: gold, eyeMat: eyeM, hornStyle: 'finCrest', hornMat: crimson, snoutLen: 0.65 });
    head.position.set(0, 1.25, 0.55);
    rig.body.add(head); rig.head = head; rig.jaw = jaw;
    const wL = K.makeWing('feathered', 1.85, 0.95, gold, crimson, -1);
    const wR = K.makeWing('feathered', 1.85, 0.95, gold, crimson, 1);
    wL.position.set(-0.20, 1.22, 0.15); wR.position.set(0.20, 1.22, 0.15);
    rig.body.add(wL, wR); rig.leftWing = wL; rig.rightWing = wR;
    return K.finalize(rig, "Medium");
  };

  // 086: Crawling Claw — severed pale undead hand walking on curled bony fingers!
  M["Crawling Claw"] = (K) => {
    const rig = K.createRig("Crawling Claw");
    const flesh = K.mat(0x887c72, { rough: 0.78 });
    const bone = K.mat(0xd8ceb8, { rough: 0.6 });
    const nail = K.mat(0x282020, { rough: 0.4 });
    // Palm + severed wrist stump with exposed bone
    K.add(rig.body, K.G.box(0.46, 0.24, 0.48), flesh, [0, 0.34, 0], [-0.25, 0, 0]);
    K.add(rig.body, K.G.cyl(0.08, 0.09, 0.22, 7), bone, [0, 0.42, -0.32], [1.3, 0, 0]);
    // 5 articulated crawling fingers!
    for (let i = 0; i < 5; i++) {
      const fx = i === 4 ? -0.30 : (i - 1.5) * 0.14;
      const fz = i === 4 ? 0.05 : 0.28;
      const fg = K.makeLimb(0.42, 0.05, 0.032, flesh, { end: 'claw', clawMat: nail, bendAngle: 0.55, name: 'finger_' + i });
      fg.position.set(fx, 0.34, fz);
      fg.rotation.x = -0.35;
      rig.body.add(fg); rig.extraLegs.push(fg);
    }
    rig.head = rig.body;
    return K.finalize(rig, "Tiny");
  };

  // 087: Swarm of Crawling Claws — writhing skittering pack of 9 severed undead hands
  M["Swarm of Crawling Claws"] = (K) => {
    const rig = K.createRig("Swarm of Crawling Claws");
    const flesh = K.mat(0x7e726a, { rough: 0.8 });
    const bone = K.mat(0xd4c8b0, { rough: 0.6 });
    for (let i = 0; i < 9; i++) {
      const ang = (i / 9) * Math.PI * 2;
      const rad = i === 0 ? 0 : 0.45 + (i % 2) * 0.32;
      const h = K.grp('hand_' + i);
      h.position.set(Math.cos(ang) * rad, 0.18 + (i % 3) * 0.12, Math.sin(ang) * rad);
      h.rotation.y = ang + 1.2;
      K.add(h, K.G.box(0.24, 0.12, 0.26), flesh, [0, 0.12, 0]);
      K.add(h, K.G.cyl(0.04, 0.045, 0.14, 5), bone, [0, 0.16, -0.18], [1.3, 0, 0]);
      for (let f = -1; f <= 1; f++) {
        K.add(h, K.G.cyl(0.02, 0.025, 0.22, 4), flesh, [f * 0.08, 0.02, 0.18], [0.45, 0, 0]);
      }
      rig.body.add(h); rig.tentacles.push(h);
    }
    return K.finalize(rig, "Medium");
  };

  // 088: Cultist — hooded crimson-robed zealot holding a curved ritual sickle
  M["Cultist"] = (K) => K.buildHumanoid({
    name: "Cultist", size: "Medium", helm: "hood", helmColor: 0x4c1a1c, skinColor: 0xc29e82,
    armorColor: 0x3e1618, clothColor: 0x4e1a1e, accentColor: 0x9c7a38, eyeColor: 0xffaa22,
    lowerBody: "robe", rightWeapon: "sickle", weaponColor: 0xb0b8c0, width: 0.92, heightMul: 0.98
  });

  // 089: Cultist Fanatic — masked dark-hooded fanatic with spiked mantle, pact dagger & sacrificial tome
  M["Cultist Fanatic"] = (K) => K.buildHumanoid({
    name: "Cultist Fanatic", size: "Medium", helm: "hood", helmColor: 0x2a1018, skinColor: 0xb8967c,
    armorColor: 0x36121c, clothColor: 0x5c1824, accentColor: 0xd49c36, eyeColor: 0xff4422,
    lowerBody: "robe", cape: true, pauldrons: true, rightWeapon: "dagger", weaponColor: 0xff4433, weaponGlow: 0xbb1111,
    leftWeapon: "tome", leftWeaponColor: 0x621820, width: 0.98, heightMul: 1.02
  });

  // 090: Cultist Hierophant — towering mitred high priest of darkness with golden censor staff & floating rune halo
  M["Cultist Hierophant"] = (K) => K.buildHumanoid({
    name: "Cultist Hierophant", size: "Medium", helm: "mitre", helmColor: 0x5a101c, skinColor: 0xb49684,
    armorColor: 0x260c14, clothColor: 0x5c1420, accentColor: 0xebc04a, eyeColor: 0xffcc22,
    lowerBody: "robe", cape: true, collar: true, pauldrons: true, halo: true,
    rightWeapon: "staff", weaponColor: 0xff6633, weaponGlow: 0xdd3300, leftWeapon: "orb", leftWeaponColor: 0xffcc33, leftWeaponGlow: 0xffaa00,
    width: 1.06, heightMul: 1.12
  });

  // 091: Aberrant Cultist — purple-robed eldritch warlock with one tentacled arm & psychic eye-staff
  M["Aberrant Cultist"] = (K) => K.buildHumanoid({
    name: "Aberrant Cultist", size: "Medium", helm: "hood", helmColor: 0x341c4e, skinColor: 0x9888aa,
    armorColor: 0x281840, clothColor: 0x442264, accentColor: 0xd058ff, eyeColor: 0xff44ee,
    lowerBody: "robe", cape: true, rightWeapon: "staff", weaponColor: 0xe055ff, weaponGlow: 0xaa22ee,
    width: 0.98, heightMul: 1.04,
    extraFn: (rig, torso) => {
      const t = K.makeChain(5, 0.08, 0.025, 0.24, K.mat(0x6e388a), { dir: [-0.7, -0.1, 0.65], tip: 'eye', tipMat: K.mat(0xff44ee, { emissive: 0xff22dd, emissiveIntensity: 1.0 }), name: 'abTent' });
      t.position.set(-0.40, 0.62, 0.12);
      torso.add(t); rig.tentacles.push(t);
    }
  });

  // 092: Death Cultist — skull-masked grim reaper adept wielding a glowing necrotic war-scythe
  M["Death Cultist"] = (K) => K.buildHumanoid({
    name: "Death Cultist", size: "Medium", skull: true, skinColor: 0xd4ccb8, armorColor: 0x1a1820,
    clothColor: 0x24202c, accentColor: 0x58e882, eyeColor: 0x55ff77, lowerBody: "robe", cape: true,
    rightWeapon: "scythe", weaponColor: 0x58ff88, weaponGlow: 0x22cc55, width: 1.0, heightMul: 1.08
  });

  // 093: Elemental Cultist — storm-and-flame garbed elemental fanatic with blazing flail & orbiting crystal shards
  M["Elemental Cultist"] = (K) => K.buildHumanoid({
    name: "Elemental Cultist", size: "Medium", helm: "horned", helmColor: 0x325878, hornColor: 0xff6622,
    skinColor: 0xc29678, armorColor: 0x28425e, clothColor: 0x98361a, accentColor: 0xff8822, eyeColor: 0x55ddff,
    cape: true, rightWeapon: "flail", weaponColor: 0xff6618, weaponGlow: 0xff3300, width: 1.02, heightMul: 1.04,
    extraFn: (rig, torso) => {
      const colors = [0xff5518, 0x55ccff, 0x66cc44, 0xd8d8ff];
      colors.forEach((c, i) => {
        const ang = (i / 4) * Math.PI * 2;
        K.add(torso, K.G.oct(0.11, 0), K.mat(c, { emissive: c, emissiveIntensity: 0.9 }), [Math.cos(ang) * 0.68, 0.72, Math.sin(ang) * 0.68]);
      });
    }
  });

  // 094: Fiend Cultist — horned devil-masked zealot in charred iron robes with infernal cleaver & hellfire orb
  M["Fiend Cultist"] = (K) => K.buildHumanoid({
    name: "Fiend Cultist", size: "Medium", helm: "horned", helmColor: 0x621414, hornColor: 0x221010,
    skinColor: 0xb08474, armorColor: 0x361414, clothColor: 0x581416, accentColor: 0xff5518, eyeColor: 0xffaa22,
    lowerBody: "robe", cape: true, pauldrons: true, rightWeapon: "axe", weaponColor: 0xff5518, weaponGlow: 0xdd2200,
    leftWeapon: "orb", leftWeaponColor: 0xff6618, leftWeaponGlow: 0xff3300, width: 1.04, heightMul: 1.05
  });

  // 095: Cyclops Oracle — towering one-eyed seer giant draped in starry mystic shawls & radiant sun-staff
  M["Cyclops Oracle"] = (K) => K.buildHumanoid({
    name: "Cyclops Oracle", size: "Huge", cyclops: true, skinColor: 0x8a7e78, armorColor: 0x42385c,
    clothColor: 0x32284c, accentColor: 0xf0c858, eyeColor: 0xffe866, beardColor: 0xc8c8d4,
    lowerBody: "robe", cape: true, rightWeapon: "staff", weaponColor: 0xffee77, weaponGlow: 0xffbb22,
    leftWeapon: "orb", leftWeaponColor: 0x99ccff, leftWeaponGlow: 0x5588ff, width: 1.24, heightMul: 1.20
  });

  // 096: Cyclops Sentry — massive muscular one-eyed giant in crude hide pelts wielding a colossal stone club
  M["Cyclops Sentry"] = (K) => K.buildHumanoid({
    name: "Cyclops Sentry", size: "Huge", cyclops: true, skinColor: 0x9c826c, armorColor: 0x644830,
    clothColor: 0x4e3622, accentColor: 0x8e7c68, eyeColor: 0xd84422, hairColor: 0x3c281a,
    bareArms: true, bellyBulge: true, rightWeapon: "greatclub", weaponColor: 0x7c7872, width: 1.36, heightMul: 1.18
  });

  // 097: Dao — jewel-encrusted earthen genie rising from an animated swirling dust-and-shale vortex with golden maul & ornate turban (no football-pad shoulders!)
  M["Dao"] = (K) => K.buildHumanoid({
    name: "Dao", size: "Large", faceStyle: "giant", helm: "turban", helmColor: 0x8c6828, skinColor: 0x7e6c54, skinMetal: 0.25,
    armorColor: 0x58442c, armorMetal: 0.55, clothColor: 0x6e4e20, accentColor: 0x48e088, eyeColor: 0xffe066,
    lowerBody: "genieVortex", vortexColor: 0x645440, vortexGlow: 0x48c878, flyHeight: 0.44,
    beardColor: 0x3a2c1e, bareChest: true, bareArms: true,
    rightWeapon: "maul", weaponColor: 0xd8a840, width: 1.24, heightMul: 1.14
  });

  // 098: Darkmantle — hovering squid-like stalactite mimic with ribbed umbrella tentacles & spiked crown
  M["Darkmantle"] = (K) => {
    const rig = K.createRig("Darkmantle");
    const hide = K.mat(0x3a3642, { rough: 0.65 });
    const web = K.mat(0x52485c, { rough: 0.72, doubleSided: true });
    const eyeM = K.mat(0xff3838, { emissive: 0xdd1111, emissiveIntensity: 0.95 });
    rig.floating = true; rig.flyHeight = 0.85;
    K.add(rig.body, K.G.cone(0.55, 1.05, 8), hide, [0, 1.05, 0]);
    K.add(rig.body, K.G.sphere(0.42, 9, 7), hide, [0, 0.72, 0]);
    K.add(rig.body, K.G.sphere(0.06, 6, 5), eyeM, [-0.15, 0.78, 0.36]);
    K.add(rig.body, K.G.sphere(0.06, 6, 5), eyeM, [0.15, 0.78, 0.36]);
    for (let i = 0; i < 6; i++) {
      const ang = (i / 6) * Math.PI * 2;
      const tn = K.makeChain(4, 0.07, 0.02, 0.24, web, { dir: [Math.cos(ang) * 0.45, -0.85, Math.sin(ang) * 0.45], name: 'dmTent_' + i });
      tn.position.set(Math.cos(ang) * 0.34, 0.62, Math.sin(ang) * 0.34);
      rig.body.add(tn); rig.tentacles.push(tn);
    }
    rig.head = rig.body;
    return K.finalize(rig, "Small");
  };

  // 099: Death Dog — gaunt mangy two-headed desert hound with glowing crimson eyes & jagged spine
  M["Death Dog"] = (K) => K.buildQuadruped({
    name: "Death Dog", size: "Medium", skinColor: 0x3e322c, accentColor: 0x6c5448, eyeColor: 0xff3322,
    width: 0.84, length: 1.55, legLen: 0.76, footEnd: "paw", headCount: 2, hornStyle: "ears", snoutLen: 0.88,
    tailSegs: 4, tailSpines: true
  });

  // 100: Death Knight — terrifying crowned skeletal warlord in obsidian spiked plate with blazing hellfire greatsword
  M["Death Knight"] = (K) => K.buildHumanoid({
    name: "Death Knight", size: "Medium", skull: true, crown: true, skinColor: 0xcec4b0,
    armorColor: 0x1e1c24, armorMetal: 0.88, armorRough: 0.25, clothColor: 0x5c1018, accentColor: 0x9c8248,
    eyeColor: 0xff3318, cape: true, collar: true, pauldrons: true, spikedPauldrons: true,
    rightWeapon: "greatsword", weaponColor: 0xff5518, weaponGlow: 0xff2200, leftWeapon: "orb", leftWeaponColor: 0xff4410, leftWeaponGlow: 0xff1100,
    width: 1.18, heightMul: 1.12
  });

  // 101: Death Knight Aspirant — cursed horned-helm blackguard knight with runed longsword & tower shield
  M["Death Knight Aspirant"] = (K) => K.buildHumanoid({
    name: "Death Knight Aspirant", size: "Medium", helm: "horned", helmColor: 0x26242c, hornColor: 0x706c74,
    skinColor: 0x585258, armorColor: 0x2c2a34, armorMetal: 0.84, clothColor: 0x48141c, accentColor: 0x8e96a2,
    eyeColor: 0xff4422, cape: true, pauldrons: true, rightWeapon: "longsword", weaponColor: 0x8833dd, weaponGlow: 0x6611bb,
    leftWeapon: "shield", leftWeaponColor: 0x221e28, width: 1.12, heightMul: 1.06
  });

  // 102: Death Tyrant — ICONIC sculpted beholder skull orb with blazing negative-energy star inside anchored hollow socket & 10 orbiting spectral eye-stars
  M["Death Tyrant"] = (K) => {
    const rig = K.createRig("Death Tyrant");
    const bone = K.mat(0xd8ccb4, { rough: 0.54, tex: 'bone' });
    const dark = K.mat(0x100814, { rough: 0.85, tex: 'none' });
    const negRed = K.mat(0xff2233, { emissive: 0xff1122, emissiveIntensity: 1.4, tex: 'none' });
    rig.floating = true; rig.flyHeight = 0.84;
    K.add(rig.body, K.sculptedSphere(0.88, 12, 9, 'craggy', 0.07), bone, [0, 0.96, 0]);
    // Anchored bony orbital socket rim & dark cavity on rig.body (never clips during head sway!)
    K.add(rig.body, K.G.sphere(0.38, 10, 7), dark, [0, 1.04, 0.72]);
    K.add(rig.body, K.G.torus(0.39, 0.08, 6, 14), bone, [0, 1.04, 0.80]);
    // Rotating blazing negative-energy star seated proud inside socket
    const head = K.grp('head'); head.position.set(0, 1.04, 0.94);
    K.add(head, K.G.oct(0.22, 0), negRed, [0, 0, 0]);
    K.add(head, K.G.oct(0.20, 0), negRed, [0, 0, 0], [Math.PI / 4, Math.PI / 4, 0]);
    rig.body.add(head); rig.head = head;
    const jaw = K.grp('jaw'); jaw.position.set(0, 0.48, 0.56);
    K.add(jaw, K.G.torus(0.36, 0.09, 6, 12, Math.PI), bone, [0, -0.06, 0.14], [Math.PI / 2, 0, Math.PI]);
    K.addToothRow(rig.body, { upper: true, mode: 'arch', count: 7, width: 0.70, zFront: 0.86, zCurve: 0.12, gumY: 0.62, len: 0.21, radius: 0.048, toothMat: bone });
    K.addToothRow(jaw, { upper: false, mode: 'arch', count: 6, interlock: true, width: 0.66, zFront: 0.28, zCurve: 0.10, gumY: 0.02, len: 0.18, radius: 0.044, toothMat: bone });
    rig.body.add(jaw); rig.jaw = jaw;
    for (let i = 0; i < 10; i++) {
      const ang = (i / 10) * Math.PI * 2;
      const es = K.grp('dtEye_' + i);
      es.position.set(Math.cos(ang) * 1.18, 1.56 + (i % 3) * 0.22, Math.sin(ang) * 0.96);
      K.add(es, K.G.oct(0.13, 0), negRed, [0, 0, 0]);
      K.add(es, K.G.torus(0.18, 0.022, 5, 10), bone, [0, 0, 0], [0.4, ang, 0]);
      rig.body.add(es); rig.eyestalks.push(es);
    }
    return K.finalize(rig, "Large");
  };

  // 103: Demilich — floating jeweled ancient skull with ruby-and-diamond teeth, glowing eye gems & necrotic halo
  M["Demilich"] = (K) => {
    const rig = K.createRig("Demilich");
    const bone = K.mat(0xd8ccb2, { rough: 0.5 });
    const gem = K.mat(0x55ddff, { emissive: 0x33aaff, emissiveIntensity: 1.2 });
    const ruby = K.mat(0xff2244, { emissive: 0xee1133, emissiveIntensity: 1.1 });
    const aura = K.mat(0x9b44ff, { emissive: 0x7722dd, emissiveIntensity: 0.9, transparent: true, opacity: 0.72 });
    rig.floating = true; rig.flyHeight = 0.85;
    const { head, jaw } = K.makeHumanoidHead({ scale: 1.5, skinMat: bone, eyeMat: gem, skull: true, crownMat: K.mat(0xe0b440, { metal: 0.85, rough: 0.25 }) });
    head.position.set(0, 0.65, 0);
    // Jeweled teeth
    for (let i = -2; i <= 2; i++) {
      K.add(jaw, K.G.oct(0.045, 0), i % 2 === 0 ? gem : ruby, [i * 0.08, 0.04, 0.26]);
    }
    rig.body.add(head); rig.head = head; rig.jaw = jaw;
    K.add(rig.body, K.G.torus(0.75, 0.035, 6, 20), aura, [0, 0.72, 0], [0.55, 0.3, 0]);
    K.add(rig.body, K.G.torus(0.62, 0.028, 6, 20), gem, [0, 0.72, 0], [-0.45, 0.6, 0.2]);
    return K.finalize(rig, "Tiny");
  };

  // 104: Deva — radiant silver-skinned angel with immense white feathered wings, golden halo & glowing mace
  M["Deva"] = (K) => K.buildHumanoid({
    name: "Deva", size: "Medium", skinColor: 0xd8dce8, armorColor: 0xf4eee0, armorMetal: 0.3,
    clothColor: 0xf8f4e8, accentColor: 0xf2c848, eyeColor: 0xfff6aa, hairColor: 0xeee8d8,
    halo: true, cape: true, wings: "feathered", wingSpan: 2.55, wingColor: 0xf8f8ff, wingBoneColor: 0xe6d49c,
    rightWeapon: "mace", weaponColor: 0xffe470, weaponGlow: 0xffbb22, floating: true, flyHeight: 0.42, width: 1.0, heightMul: 1.12
  });

  // 105: Displacer Beast — ICONIC six-legged indigo-black panther with TWO long shoulder tentacles ending in spiked pads!
  M["Displacer Beast"] = (K) => K.buildQuadruped({
    name: "Displacer Beast", size: "Large", skinColor: 0x1b2036, accentColor: 0x3b4e8c, eyeColor: 0x88ff22,
    rough: 0.42, metal: 0.15, width: 0.88, length: 1.82, legLen: 0.92, legPairs: 3, footEnd: "paw",
    hornStyle: "ears", snoutLen: 0.65, tailSegs: 6, shoulderTentacles: true, tentacleTip: "pad"
  });

  // 106: Djinni — muscular cerulean air-genie rising from an animated swirling cloud-whirlwind vortex with twin lightning scimitars
  M["Djinni"] = (K) => K.buildHumanoid({
    name: "Djinni", size: "Large", faceStyle: "giant", skinColor: 0x4e86b8, armorColor: 0xd8e8f8, clothColor: 0x245688,
    accentColor: 0xebc248, eyeColor: 0x88eeff, helm: "turban", helmColor: 0xe8f2fc, beardColor: 0x1c324a,
    lowerBody: "genieVortex", vortexColor: 0x5898d4, vortexGlow: 0xc8eeff, flyHeight: 0.50,
    bareChest: true, bareArms: true,
    rightWeapon: "scimitar", weaponColor: 0x88ddff, weaponGlow: 0x44aaff, leftWeapon: "scimitar", leftWeaponColor: 0x88ddff,
    width: 1.20, heightMul: 1.16
  });

  // 107: Doppelganger — eerie smooth pale-gray featureless humanoid mid-shift with elongated limbs
  M["Doppelganger"] = (K) => K.buildHumanoid({
    name: "Doppelganger", size: "Medium", faceless: true, skinColor: 0x9c9ca6, skinRough: 0.42,
    armorColor: 0x7e808a, armorRough: 0.45, armorMetal: 0.05, clothColor: 0x464852, accentColor: 0xc2c6d4,
    bareArms: true, armLenMul: 1.12, armEnd: "claw", width: 0.88, heightMul: 1.08,
    extraFn: (rig) => {
      // Faint glowing pale eye hollows
      const em = K.mat(0xffee88, { emissive: 0xddaa33, emissiveIntensity: 0.65 });
      K.add(rig.head, K.G.sphere(0.05, 6, 5), em, [-0.10, 0.14, 0.25], null, [1.2, 0.6, 0.5]);
      K.add(rig.head, K.G.sphere(0.05, 6, 5), em, [0.10, 0.14, 0.25], null, [1.2, 0.6, 0.5]);
    }
  });

  // 108: Dracolich — skeletal undead dragon with tattered bone wings, exposed ribs & necrotic green eye-flames
  M["Dracolich"] = (K) => K.buildDragon({
    name: "Dracolich", size: "Huge", age: "adult",
    color: 0xc8bfa6, bellyColor: 0x524c44, accentColor: 0x55ff66, hornColor: 0x887e6c, wingColor: 0x3a3240, eyeColor: 0x55ff66,
    emissive: 0x1a3818, emissiveIntensity: 0.35, wingStyle: "skeletal", hornStyle: "swept", hornLen: 1.25, spineCount: 8, tailTip: "spikes"
  });

  // 109: Dragon Turtle — gargantuan armored sea-dragon with massive spiked dome shell, hooked beak-jaws & steaming vents
  M["Dragon Turtle"] = (K) => K.buildQuadruped({
    name: "Dragon Turtle", size: "Gargantuan", skinColor: 0x2c6858, accentColor: 0x26483e, eyeColor: 0xffaa22,
    width: 1.65, length: 2.25, legLen: 0.85, footEnd: "claw", shell: true, hornStyle: "bronzeFrill", hornLen: 0.85,
    snoutLen: 0.72, tailSegs: 5, tailTip: "fin",
    extraFn: (rig, ctx) => {
      // Spikes across giant domed turtle shell
      const spM = K.mat(0x6e8878, { rough: 0.5 });
      for (let i = 0; i < 9; i++) {
        const ang = (i / 9) * Math.PI * 2;
        K.add(rig.body, K.G.cone(0.18, 0.48, 5), spM, [Math.cos(ang) * 0.78, ctx.bY + 0.68, Math.sin(ang) * 0.92]);
      }
      K.add(rig.body, K.G.cone(0.24, 0.62, 5), spM, [0, ctx.bY + 0.98, 0]);
    }
  });

  // 110: Dretch — squat bloated gray-green abyssal fiend with drooping gut, stubby horns & wicked claws
  M["Dretch"] = (K) => K.buildHumanoid({
    name: "Dretch", size: "Small", skinColor: 0x7a7e64, armorColor: 0x6e725a, clothColor: 0x4c4e3e,
    accentColor: 0x9aa278, eyeColor: 0xdd4422, bellyBulge: true, hunch: 0.32, bareArms: true,
    armEnd: "claw", footEnd: "claw", horns: true, hornScale: 0.45, width: 1.24, heightMul: 0.72
  });

  // 111: Swarm of Dretches — chaotic writhing mob of 7 bloated abyssal dretches
  M["Swarm of Dretches"] = (K) => {
    const rig = K.createRig("Swarm of Dretches");
    const skin = K.mat(0x74785e, { rough: 0.82 });
    const eyeM = K.mat(0xff3322, { emissive: 0xdd1100, emissiveIntensity: 0.9 });
    for (let i = 0; i < 7; i++) {
      const ang = (i / 7) * Math.PI * 2;
      const r = i === 0 ? 0 : 0.72;
      const d = K.grp('dretch_' + i);
      d.position.set(Math.cos(ang) * r, 0, Math.sin(ang) * r);
      d.rotation.y = ang + 0.8;
      K.add(d, K.G.sphere(0.28, 8, 6), skin, [0, 0.36, 0], null, [1.1, 1.0, 1.05]);
      K.add(d, K.G.sphere(0.18, 7, 6), skin, [0, 0.66, 0.08]);
      K.add(d, K.G.sphere(0.035, 5, 4), eyeM, [-0.06, 0.68, 0.24]);
      K.add(d, K.G.sphere(0.035, 5, 4), eyeM, [0.06, 0.68, 0.24]);
      K.add(d, K.G.cyl(0.05, 0.04, 0.32, 5), skin, [-0.26, 0.42, 0.14], [-0.6, 0, 0.3]);
      K.add(d, K.G.cyl(0.05, 0.04, 0.32, 5), skin, [0.26, 0.42, 0.14], [-0.6, 0, -0.3]);
      rig.body.add(d); rig.tentacles.push(d);
    }
    return K.finalize(rig, "Large");
  };

  // 112: Drider — MENACE PASS: sinister angular drow predator torso with sunken crimson slit eyes, swept silver locks, fangs & chitinous dark-spider lower body!
  M["Drider"] = (K) => K.buildHumanoid({
    name: "Drider", size: "Large", lowerBody: "spider", spiderColor: 0x181222,
    skinColor: 0x3c3850, armorColor: 0x241c34, armorMetal: 0.65, clothColor: 0x521636, accentColor: 0xc2b8d8,
    eyeColor: 0xff1e38, predatorEyes: true, slitEyes: true, hairColor: 0xdce0ee, sharpHair: true,
    ears: "pointed", pauldrons: true, spikedPauldrons: true,
    rightWeapon: "longsword", leftWeapon: "bow", width: 1.06, heightMul: 1.08,
    extraFn: (rig, torso, ctx) => {
      const chit = K.mat(0x16101e, { rough: 0.28, metal: 0.35, tex: 'chitin' });
      const crim = K.mat(0xb8182e, { emissive: 0x770818, emissiveIntensity: 0.55, tex: 'none' });
      const fangM = K.mat(0xeae2d2, { rough: 0.25, tex: 'bone' });
      // Sharp dark-chitin spider brow crest & crisp drow-arachnid fangs on angular jaw
      K.addBrowRidge(rig.head, { scale: 1.0, mat: chit, xInner: 0.03, xMid: 0.13, xOut: 0.23, yInner: 0.17, yPeak: 0.23, yBack: 0.19, zFront: 0.27, zMid: 0.23, zBack: 0.06, rStart: 0.032, rEnd: 0.015 });
      for (const sx of [-1, 1]) {
        K.add(rig.head, K.G.cone(0.022, 0.095, 4), fangM, [sx * 0.056, -0.055, 0.24], [Math.PI + 0.15, 0, 0]);
      }
      // Sinister crimson hourglass marking on spider abdomen
      K.add(rig.body, K.G.oct(0.16, 0), crim, [0, 1.48, -1.05], [0.4, 0, 0], [0.85, 0.22, 1.35]);
    }
  });

  // 113: Druid — woodland spellcaster in antlered leaf-hooded robes with gnarled oak staff
  M["Druid"] = (K) => K.buildHumanoid({
    name: "Druid", size: "Medium", helm: "hood", helmColor: 0x36542c, skinColor: 0xc8a282,
    armorColor: 0x4a3824, clothColor: 0x3a5c2e, accentColor: 0x82c444, eyeColor: 0x99ee55,
    lowerBody: "robe", cape: true, beardColor: 0x624830,
    rightWeapon: "staff", weaponColor: 0x77ee44, weaponGlow: 0x44bb22, width: 0.96, heightMul: 1.02
  });

  // 114: Dryad — graceful wood-nymph spirit with leafy hair-crown, bark-draped form & briar whip
  M["Dryad"] = (K) => K.buildHumanoid({
    name: "Dryad", size: "Medium", skinColor: 0x8ea868, armorColor: 0x5c7c3e, clothColor: 0x3e622a,
    accentColor: 0xf4a8c0, eyeColor: 0xccff55, hairColor: 0x488232, ears: "pointed", lowerBody: "robe",
    rightWeapon: "whip", weaponColor: 0x487a2e, width: 0.82, heightMul: 1.04,
    extraFn: (rig, torso, ctx) => {
      // Blossom crown & sprouting twig antlers
      for (let i = 0; i < 6; i++) {
        const ang = (i / 6) * Math.PI * 2;
        K.add(rig.head, K.G.sphere(0.06, 6, 5), ctx.accent, [Math.cos(ang) * 0.26, 0.34, Math.sin(ang) * 0.26]);
      }
    }
  });

})(window);
