/* ============================================================================
   Procedural 3D Monster Models: T – Z (51 Monsters, #357–#407)
   Every monster has its own individually specified silhouette & anatomy.
   ============================================================================ */
(function (global) {
  'use strict';
  const M = global.MONSTER_MODELS = global.MONSTER_MODELS || {};

  // 357: Tarrasque — ICONIC GARGANTUAN CR 30 KAIJU: towering bipedal titan with armored spiked carapace shell, sweeping bull horns, huge fanged jaws & spiked tail!
  M["Tarrasque"] = (K) => {
    const rig = K.createRig("Tarrasque");
    const hide = K.mat(0x52463a, { rough: 0.72 });
    const shell = K.mat(0x3a322c, { rough: 0.55, metal: 0.25 });
    const hornM = K.mat(0xd8ccb4, { rough: 0.35 });
    const eyeM = K.mat(0xff4418, { emissive: 0xff2200, emissiveIntensity: 1.2 });
    // Massive hunched dinosaur torso + colossal domed spiked carapace!
    K.add(rig.body, K.G.sphere(1.25, 14, 10), hide, [0, 1.85, 0], null, [1.15, 1.05, 1.48]);
    K.add(rig.body, K.G.sphere(1.38, 14, 10), shell, [0, 2.38, -0.35], [-0.25, 0, 0], [1.12, 0.78, 1.38]);
    for (let i = 0; i < 12; i++) {
      const ang = (i / 12) * Math.PI * 2;
      K.add(rig.body, K.G.cone(0.22, 0.85, 5), hornM, [Math.cos(ang) * 0.95, 2.82 + (i % 2) * 0.28, -0.35 + Math.sin(ang) * 1.1], [-0.25, 0, -Math.cos(ang) * 0.35]);
    }
    // Enormous muscular hind legs + clawed forelimbs
    const lL = K.makeLimb(1.55, 0.42, 0.28, hide, { end: 'claw', clawMat: hornM, bendAngle: 0.28, name: 'leftLeg' });
    const lR = K.makeLimb(1.55, 0.42, 0.28, hide, { end: 'claw', clawMat: hornM, bendAngle: 0.28, name: 'rightLeg' });
    lL.position.set(-0.95, 1.45, -0.25); lR.position.set(0.95, 1.45, -0.25);
    rig.body.add(lL, lR); rig.leftLeg = lL; rig.rightLeg = lR;
    const aL = K.makeLimb(1.28, 0.28, 0.18, hide, { end: 'claw', clawMat: hornM, name: 'leftArm' });
    const aR = K.makeLimb(1.28, 0.28, 0.18, hide, { end: 'claw', clawMat: hornM, name: 'rightArm' });
    aL.position.set(-1.12, 2.05, 0.95); aR.position.set(1.12, 2.05, 0.95);
    aL.rotation.x = -0.55; aR.rotation.x = -0.55;
    rig.body.add(aL, aR); rig.leftArm = aL; rig.rightArm = aR;
    // Giant horned kaiju head & snapping jaws
    const neck = K.grp('neck'); neck.position.set(0, 2.25, 1.38);
    const { head, jaw } = K.makeJawedHead({ scale: 1.42, skinMat: hide, accentMat: shell, eyeMat: eyeM, hornMat: hornM, hornStyle: 'bull', hornLen: 1.45, chinSpikes: true, snoutLen: 0.92, teeth: 5 });
    head.position.set(0, 0.22, 0.45);
    neck.add(head); rig.body.add(neck); rig.neck = neck; rig.head = head; rig.jaw = jaw;
    // Huge spiked sweeping tail
    const tail = K.makeChain(7, 0.56, 0.10, 0.62, hide, { dir: [0, -0.05, -1], spines: true, spineMat: hornM, tip: 'club', tipMat: shell, name: 'tail' });
    tail.position.set(0, 1.55, -1.55); rig.body.add(tail); rig.tail = tail;
    return K.finalize(rig, "Gargantuan");
  };

  // 358: Thri-kreen Marauder — ICONIC FOUR-ARMED praying-mantis desert warrior with chitin thorax, antennae & double-bladed gythka!
  M["Thri-kreen Marauder"] = (K) => K.buildHumanoid({
    name: "Thri-kreen Marauder", size: "Medium", skinColor: 0x9c7c3e, skinRough: 0.38, armorColor: 0x7c5e2c,
    clothColor: 0x5c4220, accentColor: 0xd8b458, eyeColor: 0x221a10, digitigrade: true, footEnd: "claw",
    bareArms: true, armEnd: "claw", extraArmPairs: 1, extraArmEnd: "claw",
    rightWeapon: "gythka", weaponColor: 0xd8ccb4, width: 0.90, heightMul: 1.08,
    extraFn: (rig, torso, ctx) => {
      for (const sx of [-1, 1]) {
        K.add(rig.head, K.G.cyl(0.015, 0.025, 0.55, 5), ctx.accent, [sx * 0.12, 0.42, 0.14], [0.45, 0, -sx * 0.42]);
      }
      K.add(torso, K.G.sphere(0.32, 9, 7), ctx.skin, [0, 0.12, -0.40], null, [0.85, 0.78, 1.35]);
    }
  });

  // 359: Thri-kreen Psion — glowing emerald-chitin 4-armed mantis psychic with shimmering crystal blade & floating psionic halo!
  M["Thri-kreen Psion"] = (K) => K.buildHumanoid({
    name: "Thri-kreen Psion", size: "Medium", skinColor: 0x4e8c58, skinRough: 0.30, armorColor: 0x366444,
    clothColor: 0x4a2468, accentColor: 0xdd66ff, eyeColor: 0xee66ff, digitigrade: true, footEnd: "claw",
    bareArms: true, armEnd: "claw", extraArmPairs: 1, extraArmEnd: "claw",
    rightWeapon: "greatsword", weaponColor: 0xdd66ff, weaponGlow: 0xaa22ee, leftWeapon: "orb", leftWeaponColor: 0x66e8ff, leftWeaponGlow: 0x22bbff,
    width: 0.92, heightMul: 1.12,
    extraFn: (rig, torso, ctx) => {
      for (const sx of [-1, 1]) {
        K.add(rig.head, K.G.cyl(0.015, 0.025, 0.58, 5), ctx.accent, [sx * 0.12, 0.44, 0.14], [0.45, 0, -sx * 0.42]);
      }
      K.add(torso, K.G.torus(0.65, 0.025, 6, 18), K.mat(0xee66ff, { emissive: 0xbb22ee, emissiveIntensity: 1.0 }), [0, 0.85, -0.15]);
    }
  });

  // 360: Tough — burly tavern-brawler street enforcer in studded leather vest gripping a heavy iron mace
  M["Tough"] = (K) => K.buildHumanoid({
    name: "Tough", size: "Medium", skinColor: 0xc69878, armorColor: 0x523c2c, clothColor: 0x3c2e24,
    accentColor: 0x8c8478, eyeColor: 0x281e18, hairColor: 0x3a281c, bareArms: true,
    rightWeapon: "mace", width: 1.16, heightMul: 1.02
  });

  // 361: Tough Boss — scarred heavy-shouldered gang kingpin in iron breastplate wielding a warhammer & heavy crossbow
  M["Tough Boss"] = (K) => K.buildHumanoid({
    name: "Tough Boss", size: "Medium", skinColor: 0xbe8e6e, armorColor: 0x42444a, armorMetal: 0.68,
    clothColor: 0x6e201a, accentColor: 0xc8a040, eyeColor: 0x241c16, beardColor: 0x2e2018,
    pauldrons: true, bareArms: true, rightWeapon: "warhammer", leftWeapon: "crossbow", width: 1.28, heightMul: 1.08
  });

  // 362: Treant — ancient colossal bearded elder tree-shepherd with deep mossy bark, massive gnarled branch-arms & leafy crown!
  M["Treant"] = (K) => {
    const rig = K.createRig("Treant");
    const bark = K.mat(0x46321e, { rough: 0.95 });
    const moss = K.mat(0x3a6428, { rough: 0.9 });
    const leaf = K.mat(0x4e7c30, { rough: 0.86 });
    const eyeM = K.mat(0xaaff55, { emissive: 0x66dd22, emissiveIntensity: 0.95 });
    K.add(rig.body, K.G.cyl(0.58, 0.82, 2.8, 10), bark, [0, 1.72, 0]);
    const head = K.grp('head'); head.position.set(0, 2.25, 0.58);
    K.add(head, K.G.sphere(0.11, 7, 6), eyeM, [-0.22, 0.18, 0]);
    K.add(head, K.G.sphere(0.11, 7, 6), eyeM, [0.22, 0.18, 0]);
    // Hanging mossy treant beard
    K.add(head, K.G.cone(0.45, 0.95, 7), moss, [0, -0.52, 0.08], [Math.PI, 0, 0]);
    const jaw = K.grp('jaw'); jaw.position.set(0, -0.14, 0);
    K.add(jaw, K.G.box(0.42, 0.16, 0.22), bark, [0, -0.05, 0]);
    head.add(jaw); rig.body.add(head); rig.head = head; rig.jaw = jaw;
    const aL = K.makeLimb(1.75, 0.24, 0.12, bark, { end: 'claw', name: 'leftArm' });
    const aR = K.makeLimb(1.75, 0.24, 0.12, bark, { end: 'claw', name: 'rightArm' });
    aL.position.set(-0.72, 2.45, 0); aR.position.set(0.72, 2.45, 0);
    aL.rotation.z = 0.55; aR.rotation.z = -0.55;
    rig.body.add(aL, aR); rig.leftArm = aL; rig.rightArm = aR;
    const lL = K.makeLimb(1.15, 0.28, 0.20, bark, { end: 'claw', name: 'leftLeg' });
    const lR = K.makeLimb(1.15, 0.28, 0.20, bark, { end: 'claw', name: 'rightLeg' });
    lL.position.set(-0.46, 1.12, 0); lR.position.set(0.46, 1.12, 0);
    rig.body.add(lL, lR); rig.leftLeg = lL; rig.rightLeg = lR;
    const crown = [[0, 3.6, 0, 1.15], [-0.95, 3.25, 0.2, 0.85], [0.95, 3.3, -0.15, 0.88], [0, 3.95, -0.35, 0.80], [-0.45, 3.4, -0.7, 0.72]];
    crown.forEach(([x, y, z, r], i) => K.add(rig.body, K.G.dod(r, 1), i % 2 === 0 ? moss : leaf, [x, y, z]));
    return K.finalize(rig, "Huge");
  };

  // 363: Troglodyte — hunched olive-gray subterranean cave-lizard with jagged dorsal crest, tail & feral claws
  M["Troglodyte"] = (K) => K.buildHumanoid({
    name: "Troglodyte", size: "Medium", headType: "beast", hornStyle: "finCrest", snoutLen: 0.62,
    skinColor: 0x626c52, armorColor: 0x4e5642, clothColor: 0x3c4032, accentColor: 0x8a9668, eyeColor: 0xffcc22,
    hunch: 0.34, bareArms: true, armEnd: "claw", footEnd: "claw", digitigrade: true, tail: true, tailSpines: true,
    width: 0.94, heightMul: 0.92
  });

  // 364: Troll — ICONIC gangly towering green-skinned regenerating horror with long rubbery arms, huge crooked nose, wild hair & rending claws!
  M["Troll"] = (K) => K.buildHumanoid({
    name: "Troll", size: "Large", skinColor: 0x4a7846, armorColor: 0x3e663c, clothColor: 0x4a3826,
    accentColor: 0x86b462, eyeColor: 0xffee22, hairColor: 0x1e2e1c, ears: "pointed", tusks: true,
    hunch: 0.28, bareArms: true, armLenMul: 1.42, armEnd: "claw", footEnd: "claw", width: 1.04, heightMul: 1.24,
    extraFn: (rig) => {
      // Iconic long hooked troll nose
      K.add(rig.head, K.G.cone(0.08, 0.38, 5), K.mat(0x4a7846), [0, 0.08, 0.36], [1.75, 0, 0]);
    }
  });

  // 365: Troll Limb — severed animated writhing green troll arm crawling & slashing independently!
  M["Troll Limb"] = (K) => {
    const rig = K.createRig("Troll Limb");
    const skin = K.mat(0x4a7846, { rough: 0.72 });
    const bone = K.mat(0xe0d6c0, { rough: 0.55 });
    const claw = K.mat(0x28241e, { rough: 0.4 });
    const limb = K.makeChain(4, 0.16, 0.12, 0.32, skin, { dir: [0, 0.15, 1], name: 'tail' });
    limb.position.set(0, 0.26, -0.45); rig.body.add(limb); rig.tail = limb;
    K.add(rig.body, K.G.cyl(0.07, 0.08, 0.24, 6), bone, [0, 0.28, -0.58], [Math.PI / 2, 0, 0]);
    const hand = K.grp('head'); hand.position.set(0, 0.42, 0.78);
    K.add(hand, K.G.sphere(0.18, 8, 6), skin, [0, 0, 0]);
    for (let i = -1; i <= 1; i++) {
      K.add(hand, K.G.cone(0.045, 0.34, 5), claw, [i * 0.10, -0.05, 0.22], [1.45, 0, 0]);
    }
    rig.body.add(hand); rig.head = hand;
    return K.finalize(rig, "Small");
  };

  // 366: Ultroloth — eerie slender gray-skinned yugoloth overlord in flowing high-collared dark mantle with TWO huge hypnotic glowing rainbow eyes!
  M["Ultroloth"] = (K) => K.buildHumanoid({
    name: "Ultroloth", size: "Medium", faceless: true, skinColor: 0x7c828c, armorColor: 0x20182a,
    clothColor: 0x361c46, accentColor: 0xd8a840, lowerBody: "robe", cape: true, collar: true, pauldrons: true,
    rightWeapon: "longsword", weaponColor: 0xff66aa, weaponGlow: 0xdd2288, width: 0.88, heightMul: 1.18,
    extraFn: (rig) => {
      const hyp = K.mat(0xff55dd, { emissive: 0xff22cc, emissiveIntensity: 1.3 });
      K.add(rig.head, K.G.sphere(0.095, 8, 6), hyp, [-0.11, 0.14, 0.25], null, [1.3, 0.75, 0.6]);
      K.add(rig.head, K.G.sphere(0.095, 8, 6), hyp, [0.11, 0.14, 0.25], null, [1.3, 0.75, 0.6]);
    }
  });

  // 367: Umber Hulk — ICONIC hulking armored beetle-gorilla cave burrower with FOUR eyes (2 compound + 2 hypnotic), massive mandibles & digging claws!
  M["Umber Hulk"] = (K) => K.buildHumanoid({
    name: "Umber Hulk", size: "Large", skinColor: 0x5c4c38, skinRough: 0.48, armorColor: 0x423628,
    armorMetal: 0.25, clothColor: 0x2e241c, accentColor: 0x9c8256, eyeColor: 0xffcc22,
    hunch: 0.30, bareArms: true, armEnd: "claw", armLenMul: 1.18, footEnd: "claw", width: 1.56, heightMul: 1.12,
    extraFn: (rig, torso, ctx) => {
      // Armored beetle carapace + 4 eyes + giant lower mandibles
      K.add(torso, K.G.sphere(0.62, 10, 8), ctx.armor, [0, 0.56, -0.22], null, [1.22, 1.05, 0.82]);
      const hyp = K.mat(0xff44cc, { emissive: 0xdd22aa, emissiveIntensity: 1.0 });
      K.add(rig.head, K.G.sphere(0.055, 6, 5), hyp, [-0.14, 0.24, 0.26]);
      K.add(rig.head, K.G.sphere(0.055, 6, 5), hyp, [0.14, 0.24, 0.26]);
      const mandM = K.mat(0x281e14);
      K.add(rig.jaw, K.G.cone(0.08, 0.42, 5), mandM, [-0.18, 0.04, 0.26], [1.25, -0.35, 0]);
      K.add(rig.jaw, K.G.cone(0.08, 0.42, 5), mandM, [0.18, 0.04, 0.26], [1.25, 0.35, 0]);
    }
  });

  // 368: Unicorn — luminous silver-white celestial steed with long spiraled glowing golden horn, flowing mane & bearded chin
  M["Unicorn"] = (K) => K.buildQuadruped({
    name: "Unicorn", size: "Large", skinColor: 0xf6f6fc, accentColor: 0xffe478, eyeColor: 0x66ddff,
    width: 0.90, length: 1.82, legLen: 1.06, footEnd: "hoof", hornStyle: "mane", hornColor: 0xeaf4ff, snoutLen: 0.92,
    tailSegs: 5, tailTip: "flame",
    extraFn: (rig) => {
      const hornM = K.mat(0xffe470, { metal: 0.7, rough: 0.2, emissive: 0xffcc33, emissiveIntensity: 0.95 });
      K.add(rig.head, K.G.cone(0.075, 1.15, 8), hornM, [0, 0.46, 0.55], [0.78, 0, 0]);
    }
  });

  // 369-373: ALL FIVE VAMPIRES (Distinct silhouettes, aristocratic garb, shadow wings & cloaks!)
  M["Vampire Familiar"] = (K) => K.buildHumanoid({
    name: "Vampire Familiar", size: "Medium", skinColor: 0xc2b6b8, armorColor: 0x32262e, clothColor: 0x5c1824,
    accentColor: 0xb89868, eyeColor: 0xff3344, hairColor: 0x1e1820, rightWeapon: "dagger", width: 0.90, heightMul: 0.98
  });
  M["Vampire Spawn"] = (K) => K.buildHumanoid({
    name: "Vampire Spawn", size: "Medium", skinColor: 0xb6aab2, armorColor: 0x2c222c, clothColor: 0x481420,
    accentColor: 0x9c2028, eyeColor: 0xff2233, hairColor: 0x18141c, hunch: 0.24, bareArms: true,
    armEnd: "claw", footEnd: "claw", width: 0.92, heightMul: 1.02
  });
  M["Vampire Nightbringer"] = (K) => K.buildHumanoid({
    name: "Vampire Nightbringer", size: "Medium", helm: "hood", helmColor: 0x1a1420,
    skinColor: 0xaaa2b2, armorColor: 0x24182a, clothColor: 0x5c1022, accentColor: 0xcc3355, eyeColor: 0xff2244,
    cape: true, collar: true, armEnd: "claw", wings: "bat", wingSpan: 2.1, wingColor: 0x20101c,
    floating: true, flyHeight: 0.35, width: 0.96, heightMul: 1.08
  });
  M["Vampire"] = (K) => K.buildHumanoid({
    name: "Vampire", size: "Medium", skinColor: 0xd4ccd4, armorColor: 0x261420, clothColor: 0x7c1020,
    accentColor: 0xe6bc48, eyeColor: 0xff2233, hairColor: 0x18141c, cape: true, collar: true,
    armEnd: "claw", width: 0.98, heightMul: 1.08
  });
  M["Vampire Umbral Lord"] = (K) => K.buildHumanoid({
    name: "Vampire Umbral Lord", size: "Medium", helm: "crown", helmColor: 0xd8a840,
    skinColor: 0xc8c0cc, armorColor: 0x181020, armorMetal: 0.78, clothColor: 0x6e0c1e, accentColor: 0xff3355,
    eyeColor: 0xff2244, cape: true, collar: true, pauldrons: true, spikedPauldrons: true,
    wings: "energy", wingSpan: 2.55, wingColor: 0x2a0c20, wingGlow: 0x991133,
    rightWeapon: "greatsword", weaponColor: 0xff3355, weaponGlow: 0xbb0822, floating: true, flyHeight: 0.42, width: 1.08, heightMul: 1.16
  });

  // 374: Vrock — towering vulture-headed abyssal demon with tattered dark feathered wings, long neck & razor talons!
  M["Vrock"] = (K) => K.buildHumanoid({
    name: "Vrock", size: "Large", headType: "beak", skinColor: 0x6a5c54, armorColor: 0x423836,
    clothColor: 0x2e2628, accentColor: 0x988c72, eyeColor: 0xffcc22, hunch: 0.28, bareArms: true,
    armEnd: "claw", footEnd: "claw", digitigrade: true,
    wings: "feathered", wingSpan: 2.65, wingColor: 0x362e32, wingBoneColor: 0x5c4c48, width: 1.12, heightMul: 1.14
  });

  // 375: Warrior Infantry — disciplined foot-soldier in iron breastplate, open helm, spear & round shield
  M["Warrior Infantry"] = (K) => K.buildHumanoid({
    name: "Warrior Infantry", size: "Medium", helm: "bandana", helmColor: 0x6c727a, skinColor: 0xc8a080,
    armorColor: 0x6c747e, armorMetal: 0.65, clothColor: 0x5c3424, accentColor: 0xb09860, eyeColor: 0x2c221a,
    rightWeapon: "spear", leftWeapon: "shield", leftWeaponColor: 0x68523c, width: 1.0, heightMul: 1.0
  });

  // 376: Warrior Veteran — battle-scarred seasoned mercenary in half-plate with steel pauldrons & two-handed greatsword
  M["Warrior Veteran"] = (K) => K.buildHumanoid({
    name: "Warrior Veteran", size: "Medium", skinColor: 0xc09474, armorColor: 0x76808c, armorMetal: 0.8,
    clothColor: 0x5c241e, accentColor: 0xd0a848, eyeColor: 0x261e16, beardColor: 0x4c3828,
    pauldrons: true, rightWeapon: "greatsword", width: 1.10, heightMul: 1.04
  });

  // 377: Warrior Commander — imposing plumed field marshal in gilded full plate with sweeping crimson cape, greatsword & heraldic shield
  M["Warrior Commander"] = (K) => K.buildHumanoid({
    name: "Warrior Commander", size: "Medium", helm: "knight", helmColor: 0xaab4c0, helmMetal: 0.88, plumeColor: 0xb81e24,
    skinColor: 0xc49878, armorColor: 0x9aa4b0, armorMetal: 0.88, clothColor: 0x8a1c22, accentColor: 0xebc044,
    eyeColor: 0x221a14, cape: true, collar: true, pauldrons: true, spikedPauldrons: true,
    rightWeapon: "greatsword", weaponColor: 0xdce6f2, leftWeapon: "shield", leftWeaponColor: 0x8a1c22, width: 1.18, heightMul: 1.10
  });

  // 378: Water Elemental — surging translucent crashing ocean-wave colossus with foaming crest shoulders & liquid fists!
  M["Water Elemental"] = (K) => {
    const rig = K.createRig("Water Elemental");
    const water = K.mat(0x2884b8, { rough: 0.12, metal: 0.15, transparent: true, opacity: 0.72, emissive: 0x104468, emissiveIntensity: 0.35 });
    const foam = K.mat(0xd8f4ff, { rough: 0.25, transparent: true, opacity: 0.85, emissive: 0x66bbdd, emissiveIntensity: 0.45 });
    const eyeM = K.mat(0xaaffff, { emissive: 0x66eeff, emissiveIntensity: 1.1 });
    K.add(rig.body, K.G.cyl(0.65, 1.05, 1.85, 12), water, [0, 0.95, 0]);
    K.add(rig.body, K.G.torus(0.98, 0.18, 8, 18), foam, [0, 0.18, 0], [Math.PI / 2, 0, 0]);
    K.add(rig.body, K.G.sphere(0.75, 12, 9), water, [0, 1.75, 0.08]);
    const head = K.grp('head'); head.position.set(0, 2.35, 0.22);
    K.add(head, K.G.sphere(0.38, 10, 8), water, [0, 0, 0]);
    K.add(head, K.G.cone(0.36, 0.65, 7), foam, [0, 0.42, -0.10], [-0.45, 0, 0]);
    K.add(head, K.G.sphere(0.08, 7, 5), eyeM, [-0.14, 0.06, 0.32]);
    K.add(head, K.G.sphere(0.08, 7, 5), eyeM, [0.14, 0.06, 0.32]);
    rig.body.add(head); rig.head = head;
    const aL = K.makeChain(4, 0.24, 0.10, 0.34, water, { dir: [-0.75, -0.15, 0.55], tip: 'fin', tipMat: foam, name: 'leftArm' });
    const aR = K.makeChain(4, 0.24, 0.10, 0.34, water, { dir: [0.75, -0.15, 0.55], tip: 'fin', tipMat: foam, name: 'rightArm' });
    aL.position.set(-0.68, 1.85, 0.08); aR.position.set(0.68, 1.85, 0.08);
    rig.body.add(aL, aR); rig.leftArm = aL; rig.rightArm = aR;
    return K.finalize(rig, "Large");
  };

  // 379: Water Weird — rearing translucent crystalline water-serpent emerging from a rippling pool base!
  M["Water Weird"] = (K) => {
    const rig = K.createRig("Water Weird");
    const water = K.mat(0x44a8dc, { rough: 0.10, transparent: true, opacity: 0.68, emissive: 0x186699, emissiveIntensity: 0.4 });
    const foam = K.mat(0xe0f8ff, { transparent: true, opacity: 0.82 });
    const eyeM = K.mat(0xffffff, { emissive: 0x88eeff, emissiveIntensity: 1.0 });
    K.add(rig.body, K.G.cyl(1.05, 1.15, 0.14, 16), water, [0, 0.07, 0]);
    K.add(rig.body, K.G.torus(1.02, 0.07, 6, 20), foam, [0, 0.14, 0], [Math.PI / 2, 0, 0]);
    const neck = K.makeChain(6, 0.30, 0.14, 0.36, water, { dir: [0, 0.85, 0.25], spines: true, spineMat: foam, name: 'neck' });
    neck.position.set(0, 0.15, -0.25); rig.body.add(neck); rig.neck = neck;
    const { head, jaw } = K.makeJawedHead({ scale: 0.72, skinMat: water, accentMat: foam, eyeMat: eyeM, hornStyle: 'finCrest', snoutLen: 0.78 });
    head.position.set(0, 2.05, 0.38); rig.body.add(head); rig.head = head; rig.jaw = jaw;
    return K.finalize(rig, "Large");
  };

  // 380-384: ALL FIVE LYCANTHROPES (Each its own distinct beast-humanoid species: Bear, Boar, Rat, Tiger, Wolf!)
  M["Werebear"] = (K) => K.buildHumanoid({
    name: "Werebear", size: "Large", headType: "beast", hornStyle: "ears", snoutLen: 0.60,
    skinColor: 0x5c3e26, armorColor: 0x48301e, clothColor: 0x3c4e2c, accentColor: 0x9c8256, eyeColor: 0xffaa22,
    bellyBulge: true, bareArms: true, armEnd: "claw", footEnd: "paw", rightWeapon: "greataxe", width: 1.54, heightMul: 1.14
  });
  M["Wereboar"] = (K) => K.buildHumanoid({
    name: "Wereboar", size: "Medium", headType: "beast", hornStyle: "ears", snoutLen: 0.62,
    skinColor: 0x6c4c44, armorColor: 0x4c382c, clothColor: 0x5c241e, accentColor: 0xe6dac0, eyeColor: 0xff5522,
    bellyBulge: true, bareArms: true, footEnd: "hoof", rightWeapon: "maul", width: 1.36, heightMul: 0.98,
    extraFn: (rig, torso, ctx) => {
      K.add(rig.jaw, K.G.cone(0.065, 0.32, 5), ctx.accent, [-0.18, 0.08, 0.30], [0.4, 0, 0.3]);
      K.add(rig.jaw, K.G.cone(0.065, 0.32, 5), ctx.accent, [0.18, 0.08, 0.30], [0.4, 0, -0.3]);
    }
  });
  M["Wererat"] = (K) => K.buildHumanoid({
    name: "Wererat", size: "Medium", headType: "beast", hornStyle: "ears", snoutLen: 0.95,
    skinColor: 0x625a54, armorColor: 0x3c342e, clothColor: 0x2c2824, accentColor: 0xa88278, eyeColor: 0xff3322,
    hunch: 0.32, digitigrade: true, footEnd: "claw", rightWeapon: "sword", leftWeapon: "crossbow",
    tail: true, tailSegs: 7, tailColor: 0xa88278, tailTip: "none", width: 0.84, heightMul: 0.92
  });
  M["Weretiger"] = (K) => K.buildHumanoid({
    name: "Weretiger", size: "Medium", headType: "beast", hornStyle: "ears", snoutLen: 0.62,
    skinColor: 0xd47824, armorColor: 0x38281c, clothColor: 0x7c2218, accentColor: 0xf4e8d0, eyeColor: 0xffee33,
    bareArms: true, armEnd: "claw", footEnd: "paw", digitigrade: true, rightWeapon: "scimitar", leftWeapon: "bow",
    tail: true, tailTip: "none", width: 1.12, heightMul: 1.08
  });
  M["Werewolf"] = (K) => K.buildHumanoid({
    name: "Werewolf", size: "Medium", headType: "beast", hornStyle: "ears", snoutLen: 0.88,
    skinColor: 0x525258, armorColor: 0x3e3e44, clothColor: 0x3a2420, accentColor: 0x8e929a, eyeColor: 0xffcc18,
    hunch: 0.24, bareArms: true, armEnd: "claw", footEnd: "paw", digitigrade: true, tail: true, tailTip: "none",
    width: 1.14, heightMul: 1.08
  });

  // 385-388: WHITE DRAGONS (Feral blocky glacier snout, jagged triple ice-crown crest, thick frost-spined neck!)
  M["White Dragon Wyrmling"] = (K) => K.buildDragon({
    name: "White Dragon Wyrmling", size: "Medium", age: "wyrmling",
    color: 0xdce8f4, bellyColor: 0xb0d0e8, accentColor: 0x77ddff, hornColor: 0x98c4e0, wingColor: 0xc8dff0, eyeColor: 0x55e8ff,
    hornStyle: "iceCrest", hornLen: 0.72, snoutLen: 0.70, spineCount: 5
  });
  M["Young White Dragon"] = (K) => K.buildDragon({
    name: "Young White Dragon", size: "Large", age: "young",
    color: 0xd4e2f0, bellyColor: 0xa4c8e4, accentColor: 0x66d4ff, hornColor: 0x8cb8d8, wingColor: 0xc0d8ec, eyeColor: 0x44e0ff,
    hornStyle: "iceCrest", hornLen: 0.94, snoutLen: 0.74, spineCount: 6, widthMul: 1.10
  });
  M["Adult White Dragon"] = (K) => K.buildDragon({
    name: "Adult White Dragon", size: "Huge", age: "adult",
    color: 0xccdce8, bellyColor: 0x98c0e0, accentColor: 0x55ccff, hornColor: 0x80b0d2, wingColor: 0xb6d2e8, eyeColor: 0x33dcff,
    hornStyle: "iceCrest", hornLen: 1.18, snoutLen: 0.78, spineCount: 8, spineHeight: 1.4, widthMul: 1.18, tailTip: "spikes"
  });
  M["Ancient White Dragon"] = (K) => K.buildDragon({
    name: "Ancient White Dragon", size: "Gargantuan", age: "ancient",
    color: 0xe6f2fc, bellyColor: 0x8cb8dc, accentColor: 0x77eeff, hornColor: 0x98cae8, wingColor: 0xd0e6f8, eyeColor: 0x88ffff,
    hornStyle: "iceCrest", hornLen: 1.48, snoutLen: 0.82, spineCount: 10, spineHeight: 1.65, widthMul: 1.28, chinSpikes: true, tailTip: "spikes"
  });

  // 389: Wight — desiccated dark-armored undead general with glowing pale-blue corpse eyes, tattered cape & necrotic longsword
  M["Wight"] = (K) => K.buildHumanoid({
    name: "Wight", size: "Medium", skinColor: 0x6e7874, armorColor: 0x343840, armorMetal: 0.75,
    clothColor: 0x262834, accentColor: 0x55d8ff, eyeColor: 0x66eeff, hairColor: 0x3a3e42,
    cape: true, pauldrons: true, rightWeapon: "longsword", weaponColor: 0x66ddff, weaponGlow: 0x2299cc, leftWeapon: "bow",
    width: 1.0, heightMul: 1.06
  });

  // 390: Will-o’-Wisp — ICONIC eerie hovering glowing swamp lantern-orb of ghostly cyan-white skullfire with trailing wisps!
  M["Will-o’-Wisp"] = (K) => {
    const rig = K.createRig("Will-o’-Wisp");
    const core = K.mat(0xe6ffff, { emissive: 0x88ffee, emissiveIntensity: 1.6, rough: 0.1 });
    const halo = K.mat(0x44ffcc, { emissive: 0x22ddaa, emissiveIntensity: 1.0, transparent: true, opacity: 0.42 });
    rig.floating = true; rig.flyHeight = 0.88;
    K.add(rig.body, K.G.sphere(0.32, 12, 9), core, [0, 0.55, 0]);
    K.add(rig.body, K.G.sphere(0.55, 12, 9), halo, [0, 0.55, 0]);
    for (let i = 0; i < 4; i++) {
      const ang = (i / 4) * Math.PI * 2;
      const w = K.makeChain(3, 0.08, 0.015, 0.18, halo, { dir: [Math.cos(ang) * 0.25, -0.85, Math.sin(ang) * 0.25], name: 'wispTail_' + i });
      w.position.set(Math.cos(ang) * 0.20, 0.42, Math.sin(ang) * 0.20);
      rig.body.add(w); rig.tentacles.push(w);
    }
    rig.head = rig.body;
    return K.finalize(rig, "Tiny");
  };

  // 391: Winter Wolf — huge snow-white arctic wolf with pale ice-blue frost eyes & shaggy frosted neck ruff!
  M["Winter Wolf"] = (K) => K.buildQuadruped({
    name: "Winter Wolf", size: "Large", skinColor: 0xe2ecf6, accentColor: 0x8cc8ec, eyeColor: 0x55ddff,
    width: 0.96, length: 1.85, legLen: 0.96, footEnd: "paw", hornStyle: "mane", hornColor: 0xcce4f8,
    snoutLen: 0.92, tailSegs: 5, tailUp: true
  });

  // 392: Worg — huge snarling slate-brown wicked giant wolf with tufted ears, red eyes & bristling back fur
  M["Worg"] = (K) => K.buildQuadruped({
    name: "Worg", size: "Large", skinColor: 0x4c423c, accentColor: 0x2e2624, eyeColor: 0xff4422,
    width: 1.0, length: 1.78, legLen: 0.92, footEnd: "paw", hornStyle: "ears", snoutLen: 0.92,
    tailSegs: 5, tailSpines: true
  });

  // 393: Dire Worg — colossal scarred charcoal-black alpha wolf titan with bone-ridged mane & glowing amber predator eyes!
  M["Dire Worg"] = (K) => K.buildQuadruped({
    name: "Dire Worg", size: "Huge", skinColor: 0x282428, accentColor: 0x62585c, eyeColor: 0xffaa18,
    width: 1.24, length: 2.15, legLen: 1.12, footEnd: "claw", hornStyle: "mane", hornColor: 0x423a42,
    snoutLen: 1.0, tailSegs: 6, tailSpines: true, tailTip: "spikes"
  });

  // 394: Wraith — towering hooded Nazgul-like shadow spirit in billowing tattered black shroud with blazing crimson eyes & claw hands!
  M["Wraith"] = (K) => K.buildHumanoid({
    name: "Wraith", size: "Medium", ghostly: true, lowerBody: "ghostTail", flyHeight: 0.55,
    helm: "hood", helmColor: 0x16141e, skinColor: 0x0c0a12, skinEmissive: 0x220828,
    armorColor: 0x181420, clothColor: 0x12101a, accentColor: 0xff3344, eyeColor: 0xff2233,
    cape: true, collar: true, armEnd: "claw", leftArmPose: [-1.05], rightArmPose: [-1.05], width: 1.04, heightMul: 1.18
  });

  // 395: Wyvern — ICONIC TWO-LEGGED draconic predator with massive leathery bat wings & arching venomous scorpion-stinger tail!
  M["Wyvern"] = (K) => K.buildDragon({
    name: "Wyvern", size: "Large", age: "young", wyvernLegs: true,
    color: 0x5c4a38, bellyColor: 0x9c8868, accentColor: 0x7a5c3c, hornColor: 0x2c2218, wingColor: 0x4c3c2c, eyeColor: 0xffaa18,
    hornStyle: "swept", hornLen: 0.92, wingMul: 1.18, tailMul: 1.28, tailTip: "stinger"
  });

  // 396: Xorn — ICONIC tri-symmetrical rocky subterranean earth elemental with THREE arms, THREE legs, THREE eyes & top gaping mouth!
  M["Xorn"] = (K) => {
    const rig = K.createRig("Xorn");
    const stone = K.mat(0x7c6e58, { rough: 0.92 });
    const crust = K.mat(0x5c5040, { rough: 0.95 });
    const eyeM = K.mat(0xffcc22, { emissive: 0xdd8800, emissiveIntensity: 0.95 });
    const toothM = K.mat(0xe6dcc4, { rough: 0.4 });
    // Squat barrel torso with top vertical maw
    K.add(rig.body, K.G.cyl(0.68, 0.78, 1.05, 9), stone, [0, 0.92, 0]);
    const head = K.grp('head'); head.position.set(0, 1.48, 0);
    K.add(head, K.G.torus(0.45, 0.12, 6, 12), crust, [0, 0, 0], [Math.PI / 2, 0, 0]);
    for (let i = 0; i < 6; i++) {
      const ang = (i / 6) * Math.PI * 2;
      K.add(head, K.G.cone(0.08, 0.24, 4), toothM, [Math.cos(ang) * 0.36, 0.14, Math.sin(ang) * 0.36]);
    }
    rig.body.add(head); rig.head = head; rig.jaw = head;
    // Exact 3-fold symmetry: 3 eyes, 3 arms, 3 legs!
    for (let i = 0; i < 3; i++) {
      const ang = (i / 3) * Math.PI * 2 + Math.PI / 6;
      K.add(rig.body, K.G.sphere(0.14, 8, 6), eyeM, [Math.cos(ang) * 0.72, 1.12, Math.sin(ang) * 0.72]);
      const arm = K.makeLimb(0.88, 0.15, 0.11, stone, { end: 'claw', clawMat: crust, name: 'xArm_' + i });
      arm.position.set(Math.cos(ang) * 0.70, 1.25, Math.sin(ang) * 0.70);
      arm.rotation.set(Math.sin(ang) * 0.45, 0, -Math.cos(ang) * 0.45);
      rig.body.add(arm); rig.extraArms.push(arm);
      const leg = K.makeLimb(0.58, 0.18, 0.14, crust, { end: 'claw', name: 'xLeg_' + i });
      leg.position.set(Math.cos(ang) * 0.56, 0.52, Math.sin(ang) * 0.56);
      rig.body.add(leg); rig.extraLegs.push(leg);
    }
    return K.finalize(rig, "Medium");
  };

  // 397: Yeti — hulking snow-white shaggy arctic beast with curved ram-like horns, pale-blue face & freezing claws!
  M["Yeti"] = (K) => K.buildHumanoid({
    name: "Yeti", size: "Large", headType: "beast", hornStyle: "ram", hornColor: 0x7c8ca0, snoutLen: 0.48,
    skinColor: 0xe6eef6, armorColor: 0xd0dce8, clothColor: 0xa4b8cc, accentColor: 0x77ddff, eyeColor: 0x55ddff,
    hunch: 0.24, bareArms: true, armLenMul: 1.22, armEnd: "claw", footEnd: "paw", width: 1.42, heightMul: 1.12
  });

  // 398: Abominable Yeti — colossal jagged-horned blizzard titan yeti with icy shoulder spikes & glowing frost-blue mane!
  M["Abominable Yeti"] = (K) => K.buildHumanoid({
    name: "Abominable Yeti", size: "Huge", headType: "beast", hornStyle: "bull", hornLen: 1.35, hornColor: 0x66ccff, snoutLen: 0.52,
    skinColor: 0xd8e8f8, armorColor: 0xb8d4ec, clothColor: 0x7cb4dc, accentColor: 0x66eeff, eyeColor: 0x66ffff,
    hunch: 0.26, bareArms: true, pauldrons: true, spikedPauldrons: true, armLenMul: 1.28, armEnd: "claw", footEnd: "paw",
    width: 1.62, heightMul: 1.24
  });

  // 399: Yochlol — ICONIC melting wax-candle-like pale yellow-white handmaiden of Lolth with ONE giant red slit eye & 6 lashing tentacles!
  M["Yochlol"] = (K) => {
    const rig = K.createRig("Yochlol");
    const wax = K.mat(0xd8cfa6, { rough: 0.35 });
    const drip = K.mat(0xb8ae84, { rough: 0.4 });
    const eyeM = K.mat(0xff1c28, { emissive: 0xdd0814, emissiveIntensity: 1.2 });
    K.add(rig.body, K.G.cone(0.75, 2.05, 12), wax, [0, 1.02, 0]);
    K.add(rig.body, K.G.sphere(0.42, 10, 8), drip, [0, 1.72, 0]);
    const head = K.grp('head'); head.position.set(0, 1.65, 0.38);
    K.add(head, K.G.sphere(0.18, 10, 8), eyeM, [0, 0, 0]);
    rig.body.add(head); rig.head = head;
    for (let i = 0; i < 6; i++) {
      const ang = (i / 6) * Math.PI * 2;
      const tn = K.makeChain(5, 0.08, 0.025, 0.30, wax, { dir: [Math.cos(ang) * 0.72, 0.15, Math.sin(ang) * 0.72], name: 'yochTent_' + i });
      tn.position.set(Math.cos(ang) * 0.45, 1.15 + (i % 2) * 0.25, Math.sin(ang) * 0.45);
      rig.body.add(tn); rig.tentacles.push(tn);
    }
    return K.finalize(rig, "Medium");
  };

  // 400-404: ALL FIVE YUAN-TI (Distinct iconic anatomical forms!)
  // 400: Yuan-ti Infiltrator — lithe bronze-armored serpent-eyed cultist spy with subtle scaled patches & poisoned scimitar
  M["Yuan-ti Infiltrator"] = (K) => K.buildHumanoid({
    name: "Yuan-ti Infiltrator", size: "Medium", helm: "hood", helmColor: 0x2c4e36, skinColor: 0xb6a47e,
    armorColor: 0x3a5c3e, clothColor: 0x243e2a, accentColor: 0xd8b242, eyeColor: 0xddff22,
    rightWeapon: "scimitar", weaponColor: 0x66dd33, weaponGlow: 0x33aa11, leftWeapon: "bow", width: 0.90, heightMul: 1.0
  });
  // 401: Yuan-ti Malison (Type 1) — ICONIC human body with a COBRA SNAKE HEAD!
  M["Yuan-ti Malison (Type 1)"] = (K) => K.buildHumanoid({
    name: "Yuan-ti Malison (Type 1)", size: "Medium", headType: "beast", hornStyle: "brassPlates", snoutLen: 0.78,
    skinColor: 0x487842, armorColor: 0x8a6e2e, armorMetal: 0.65, clothColor: 0x26482c, accentColor: 0xe6be44,
    eyeColor: 0xffee22, bareArms: true, rightWeapon: "scimitar", leftWeapon: "bow", width: 0.98, heightMul: 1.04
  });
  // 402: Yuan-ti Malison (Type 2) — ICONIC human head/body with TWO WRITHING VIPERS INSTEAD OF ARMS!
  M["Yuan-ti Malison (Type 2)"] = (K) => K.buildHumanoid({
    name: "Yuan-ti Malison (Type 2)", size: "Medium", skinColor: 0x9aa476, armorColor: 0x6e5428, armorMetal: 0.55,
    clothColor: 0x2c4e32, accentColor: 0xebc244, eyeColor: 0xccff22, hairColor: 0x1e281e, bareArms: true,
    width: 0.96, heightMul: 1.04,
    extraFn: (rig, torso) => {
      // Replace forearms visually with twin striking serpent heads!
      const snk = K.mat(0x3a7a3c, { rough: 0.4 });
      const fEye = K.mat(0xffee22, { emissive: 0xffaa00, emissiveIntensity: 0.9 });
      [rig.leftArm, rig.rightArm].forEach((arm, idx) => {
        const sHead = K.makeChain(4, 0.09, 0.06, 0.18, snk, { dir: [0, -0.35, 0.85], tip: 'stinger', tipMat: fEye, name: 'snakeArm_' + idx });
        sHead.position.set(0, -0.58, 0.05);
        arm.add(sHead); rig.tentacles.push(sHead);
      });
    }
  });
  // 403: Yuan-ti Malison (Type 3) — ICONIC humanoid upper torso with a MASSIVE COILED SERPENT LOWER TAIL!
  M["Yuan-ti Malison (Type 3)"] = (K) => K.buildHumanoid({
    name: "Yuan-ti Malison (Type 3)", size: "Medium", lowerBody: "serpent", serpentMat: K.mat(0x3a7440, { rough: 0.42 }),
    skinColor: 0xa4aa80, armorColor: 0x7c5e28, armorMetal: 0.65, clothColor: 0x26482c, accentColor: 0xebc244,
    eyeColor: 0xffee22, helm: "crown", helmColor: 0xebc244, bareArms: true,
    rightWeapon: "scimitar", leftWeapon: "shield", leftWeaponColor: 0x8a6a2e, width: 1.0, heightMul: 1.06
  });
  // 404: Yuan-ti Abomination — HUGE fully serpentine gilded cobra-hooded titan with muscular clawed arms & curved great-scimitar!
  M["Yuan-ti Abomination"] = (K) => K.buildHumanoid({
    name: "Yuan-ti Abomination", size: "Large", lowerBody: "serpent", serpentMat: K.mat(0x285c36, { rough: 0.38, metal: 0.15 }),
    headType: "beast", hornStyle: "brassPlates", hornLen: 0.95, snoutLen: 0.84,
    skinColor: 0x326a3e, armorColor: 0x9c782c, armorMetal: 0.72, clothColor: 0x4c1820, accentColor: 0xf0c642,
    eyeColor: 0xffee22, bareArms: true, armEnd: "claw", pauldrons: true,
    rightWeapon: "scimitar", weaponColor: 0x77ff44, weaponGlow: 0x33cc11, weaponScale: 1.25,
    leftWeapon: "bow", tailSpines: true, width: 1.22, heightMul: 1.18
  });

  // 405: Zombie — shambling decayed corpse in torn rags with lopsided outstretched arms & sunken pale eyes
  M["Zombie"] = (K) => K.buildHumanoid({
    name: "Zombie", size: "Medium", skinColor: 0x6e7862, armorColor: 0x4c443a, clothColor: 0x3c342c,
    accentColor: 0x6a2824, eyeColor: 0xc8d4aa, hunch: 0.28, bareArms: true,
    leftArmPose: [-1.25], rightArmPose: [-1.0], width: 0.98, heightMul: 0.96
  });

  // 406: Ogre Zombie — massive stitched bloated undead ogre with exposed bone ribs, sagging jaw & rusted morningstar!
  M["Ogre Zombie"] = (K) => K.buildHumanoid({
    name: "Ogre Zombie", size: "Large", skinColor: 0x68725a, armorColor: 0x463c32, clothColor: 0x342c24,
    accentColor: 0xd8ceb4, eyeColor: 0xcce099, tusks: true, bellyBulge: true, hunch: 0.24, bareArms: true,
    rightWeapon: "morningstar", weaponColor: 0x6c6660, width: 1.48, heightMul: 1.10,
    extraFn: (rig, torso) => {
      // Exposed bone rib patch on bloated chest
      const b = K.mat(0xd8ceb4, { rough: 0.65 });
      for (let i = 0; i < 3; i++) K.add(torso, K.G.box(0.32, 0.05, 0.06), b, [0.18, 0.38 + i * 0.12, 0.34]);
    }
  });

  // 407: Beholder Zombie — decaying gray-violet rotting beholder orb with slumped crooked eyestalks & one hanging eyeball!
  M["Beholder Zombie"] = (K) => {
    const rig = K.createRig("Beholder Zombie");
    const rot = K.mat(0x5e5864, { rough: 0.85 });
    const wound = K.mat(0x521c24, { rough: 0.65 });
    const bone = K.mat(0xd4cab2, { rough: 0.6 });
    const milky = K.mat(0xc8d8b8, { emissive: 0x557744, emissiveIntensity: 0.65 });
    rig.floating = true; rig.flyHeight = 0.68;
    K.add(rig.body, K.G.ico(0.86, 2), rot, [0, 0.94, 0], [0, 0, 0.14]);
    K.add(rig.body, K.G.sphere(0.38, 10, 8), wound, [-0.52, 1.12, 0.42]);
    // Milky cataract central undead eye
    const head = K.grp('head'); head.position.set(0, 0.98, 0.72);
    K.add(head, K.G.sphere(0.34, 12, 8), milky, [0, 0, 0]);
    K.add(head, K.G.sphere(0.14, 8, 6), K.mat(0x3a4a38), [0, 0, 0.24]);
    rig.body.add(head); rig.head = head;
    const jaw = K.grp('jaw'); jaw.position.set(0, 0.48, 0.56);
    K.add(jaw, K.G.box(0.80, 0.18, 0.40), rot, [0, -0.08, 0.14], [0, 0, -0.1]);
    for (let i = -3; i <= 3; i++) {
      K.add(rig.body, K.G.cone(0.05, 0.18, 4), bone, [i * 0.12, 0.54, 0.82], [Math.PI, 0, 0]);
    }
    rig.body.add(jaw); rig.jaw = jaw;
    // 8 drooping asymmetrical undead eyestalks (some slumped/broken!)
    for (let i = 0; i < 8; i++) {
      const ang = (i / 8) * Math.PI * 2;
      const droop = i % 3 === 0 ? -0.35 : 0.42;
      const es = K.makeChain(4, 0.07, 0.035, 0.20, rot, {
        dir: [Math.cos(ang) * 0.65, droop, Math.sin(ang) * 0.55],
        tip: 'eye', tipMat: i % 2 === 0 ? milky : K.mat(0x88ff44, { emissive: 0x55cc22, emissiveIntensity: 0.85 }),
        eyeWhiteMat: bone, name: 'bzEye_' + i
      });
      es.position.set(Math.cos(ang) * 0.56, 1.45, Math.sin(ang) * 0.48);
      rig.body.add(es); rig.eyestalks.push(es);
    }
    return K.finalize(rig, "Large");
  };

})(window);
