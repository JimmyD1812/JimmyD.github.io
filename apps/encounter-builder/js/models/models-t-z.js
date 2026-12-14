/* ============================================================================
   Procedural 3D Monster Models: T – Z (51 Monsters, #357–#407)
   Every monster has its own individually specified silhouette & anatomy.
   ============================================================================ */
(function (global) {
  'use strict';
  const M = global.MONSTER_MODELS = global.MONSTER_MODELS || {};

  // 357: Tarrasque — ICONIC GARGANTUAN CR 30 KAIJU: sculpted muscular dinosaur titan, ridged domed carapace, curved bull horns, colossal jaw & spiked mace tail!
  M["Tarrasque"] = (K) => {
    const rig = K.createRig("Tarrasque");
    const hide = K.mat(0x52463a, { rough: 0.64, tex: 'scalesLarge' });
    const limbHide = K.mat(0x52463a, { rough: 0.66, tex: 'scalesFine' });
    const shell = K.mat(0x362e28, { rough: 0.46, metal: 0.30, tex: 'chitin' });
    const hornM = K.mat(0xe0d4bc, { rough: 0.30, tex: 'bone' });
    const eyeM = K.mat(0xff4418, { emissive: 0xff2200, emissiveIntensity: 1.3, tex: 'none' });
    K.add(rig.body, K.G.torsoDragon(), hide, [0, 1.90, 0], [Math.PI / 2 - 0.18, 0, 0], [1.82, 1.82, 1.62]);
    K.add(rig.body, K.G.domedShell(1.40), shell, [0, 2.40, -0.32], [-0.25, 0, 0], [1.14, 0.78, 1.40]);
    for (let i = 0; i < 10; i++) {
      const ang = (i / 10) * Math.PI * 2;
      K.addCurvedHorn(rig.body, 'swept', 0.56, 0.14, hornM, [Math.cos(ang) * 0.84, 2.62 + (i % 2) * 0.20, -0.35 + Math.sin(ang) * 1.02], Math.cos(ang) >= 0 ? 1 : -1);
    }
    const lL = K.makeLimb(1.58, 0.42, 0.26, limbHide, { smoothLeg: true, haunch: true, end: 'claw', clawMat: hornM, bendZ: -0.18, name: 'leftLeg' });
    const lR = K.makeLimb(1.58, 0.42, 0.26, limbHide, { smoothLeg: true, haunch: true, end: 'claw', clawMat: hornM, bendZ: -0.18, name: 'rightLeg' });
    lL.position.set(-0.94, 1.48, -0.25); lR.position.set(0.94, 1.48, -0.25);
    rig.body.add(lL, lR); rig.leftLeg = lL; rig.rightLeg = lR;
    const aL = K.makeLimb(1.30, 0.27, 0.16, limbHide, { smoothLeg: true, end: 'claw', clawMat: hornM, restRot: [-0.25, 0, 0], name: 'leftArm' });
    const aR = K.makeLimb(1.30, 0.27, 0.16, limbHide, { smoothLeg: true, end: 'claw', clawMat: hornM, restRot: [-0.25, 0, 0], name: 'rightArm' });
    aL.position.set(-1.12, 2.08, 0.94); aR.position.set(1.12, 2.08, 0.94);
    rig.body.add(aL, aR); rig.leftArm = aL; rig.rightArm = aR;
    const neck = K.grp('neck'); neck.position.set(0, 2.28, 1.36);
    // Proportioned cranial horns (scaled cleanly to the massive armored skull — NO oversized crescents!)
    const { head, jaw } = K.makeJawedHead({ scale: 1.44, skinMat: limbHide, accentMat: shell, eyeMat: eyeM, hornMat: hornM, hornStyle: 'bull', hornLen: 0.84, chinSpikes: true, snoutLen: 0.94, teeth: 4 });
    head.position.set(0, 0.22, 0.46);
    neck.add(head); rig.body.add(neck); rig.neck = neck; rig.head = head; rig.jaw = jaw;
    const tail = K.makeChain(6, 0.54, 0.10, 0.68, limbHide, { dir: [0, -0.05, -1], spines: true, spineMat: hornM, tip: 'club', tipMat: shell, name: 'tail' });
    tail.position.set(0, 1.56, -1.56); rig.body.add(tail); rig.tail = tail;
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

  // 362: Treant — REBUILT ancient menacing oak shepherd: deeply furrowed twisted bark trunk, gnarled splayed root-feet, carved glowing trunk face with brow/jaw, twisted branch arms with twig fingers & windswept jagged boughs (NO broccoli balls!)
  M["Treant"] = (K) => {
    const rig = K.createRig("Treant");
    const bark = K.mat(0x46301c, { rough: 0.94, tex: 'wood', bumpScale: 0.045 });
    const darkBark = K.mat(0x2d1e12, { rough: 0.96, tex: 'wood', bumpScale: 0.04 });
    const moss = K.mat(0x2f5a22, { rough: 0.88, tex: 'fur' });
    const leaf = K.mat(0x4a762c, { rough: 0.84, tex: 'feathers' });
    const eyeM = K.mat(0xaaff44, { emissive: 0x66dd11, emissiveIntensity: 1.15, tex: 'none' });

    // Deeply furrowed twisted ancient oak trunk
    const trunk = K.paintVerts(K.lathe([
      [0.82, 0.55], [0.68, 1.20], [0.58, 1.90], [0.76, 2.68], [0.62, 3.18], [0.34, 3.45]
    ], 12, { pleats: 9, pleatAmp: 0.16 }), { top: 0xffffff, bot: 0x6e5e52, inPlace: true });
    K.add(rig.body, trunk, bark);
    // Asymmetric knotty shoulder burl & spreading upper boughs
    const boughSpecs = [
      [[0.20, 2.95, 0], [0.85, 3.55, -0.25], [1.45, 4.10, -0.45]],
      [[-0.20, 3.00, 0], [-0.92, 3.62, 0.18], [-1.52, 4.02, 0.35]],
      [[0, 3.12, -0.10], [0.18, 3.85, -0.58], [0.42, 4.42, -0.88]],
      [[-0.12, 3.05, 0.12], [-0.42, 3.78, 0.52], [-0.68, 4.25, 0.72]]
    ];
    boughSpecs.forEach((pts, idx) => {
      K.add(rig.body, K.taperTube(pts, 0.24, 0.05, 6, 7), idx % 2 ? darkBark : bark);
      const tip = pts[2];
      // Jagged windswept leaf sprays perched along the tips of real branches (not round broccoli!)
      for (let k = 0; k < 4; k++) {
        const a = (k / 4) * Math.PI * 2 + idx;
        K.add(rig.body, K.G.featherBlade(), k % 2 ? leaf : moss,
          [tip[0] + Math.cos(a) * 0.25, tip[1] - 0.12, tip[2] + Math.sin(a) * 0.25],
          [0.35, a, 0.55], [0.95, 0.92, 0.65]);
      }
    });

    // Deep-carved menacing face embedded in the upper trunk with overhanging gnarled bark brows & roaring jaw!
    const head = K.grp('head'); head.position.set(0, 2.34, 0.56);
    K.addBrowRidge(head, { scale: 1.55, mat: darkBark, xInner: 0.05, xMid: 0.18, xOut: 0.28, yInner: 0.14, yPeak: 0.22, yBack: 0.15, zFront: 0.20, zMid: 0.14, zBack: -0.08, rStart: 0.06, rEnd: 0.03 });
    K.addDetailedEye(head, 0.11, eyeM, [-0.24, 0.14, 0.10], { noPupil: true, socketMat: darkBark, lean: true });
    K.addDetailedEye(head, 0.11, eyeM, [0.24, 0.14, 0.10], { noPupil: true, socketMat: darkBark, lean: true });
    // Gnarled wooden nose ridge
    K.add(head, K.taperTube([[0, 0.14, 0.10], [0, -0.02, 0.24], [0, -0.10, 0.18]], 0.085, 0.04, 5, 5), darkBark);
    const jaw = K.grp('jaw'); jaw.position.set(0, -0.18, 0.04);
    K.add(jaw, K.G.craggyRock(0.24), darkBark, [0, -0.06, 0.06], null, [1.65, 0.58, 0.78]);
    // Hanging mossy root-beard
    for (let i = -2; i <= 2; i++) {
      K.add(jaw, K.G.featherBlade(), moss, [i * 0.11, -0.12, 0.12], [0.18, i * 0.1, Math.PI], [0.42, 0.72 - Math.abs(i) * 0.10, 0.35]);
    }
    head.add(jaw); rig.body.add(head); rig.head = head; rig.jaw = jaw;

    // Twisted gnarled branch arms splitting into splayed clutching twig fingers!
    const buildBranchArm = (side, name) => {
      const arm = K.grp(name);
      const pose = K.grp('arm_pose');
      pose.rotation.set(0.10, 0, -side * 0.42);
      arm.add(pose);
      K.add(pose, K.taperTube([[0, 0, 0], [side * 0.18, -0.78, 0.18], [side * 0.06, -1.58, 0.42]], 0.24, 0.10, 6, 8), bark);
      // 4 splayed gnarled twig-fingers at wrist!
      for (let f = 0; f < 4; f++) {
        const ang = (f - 1.5) * 0.42;
        K.add(pose, K.taperTube([
          [side * 0.06, -1.56, 0.40],
          [side * 0.06 + Math.sin(ang) * 0.24, -1.86, 0.56 + Math.cos(ang) * 0.16],
          [side * 0.06 + Math.sin(ang) * 0.34, -2.08, 0.74 + Math.cos(ang) * 0.24]
        ], 0.048, 0.012, 5, 5), darkBark);
      }
      // Moss tuft on elbow
      K.add(pose, K.G.featherBlade(), moss, [side * 0.24, -0.74, 0.16], [0.3, side * 0.4, Math.PI], [0.55, 0.58, 0.4]);
      return arm;
    };
    const aL = buildBranchArm(-1, 'leftArm'); aL.position.set(-0.74, 2.52, 0.04);
    const aR = buildBranchArm(1, 'rightArm');  aR.position.set(0.74, 2.52, 0.04);
    rig.body.add(aL, aR); rig.leftArm = aL; rig.rightArm = aR;

    // Heavy splayed gnarled root-legs gripping the earth!
    const buildRootLeg = (side, name) => {
      const lg = K.grp(name);
      K.add(lg, K.taperTube([[0, 0, 0], [side * 0.18, -0.58, 0.12], [side * 0.36, -1.06, 0.44]], 0.28, 0.09, 6, 7), bark);
      K.add(lg, K.taperTube([[side * 0.10, -0.42, 0.04], [side * 0.44, -0.88, -0.14], [side * 0.68, -1.08, -0.34]], 0.18, 0.05, 5, 6), darkBark);
      K.add(lg, K.taperTube([[side * 0.04, -0.52, 0.14], [side * 0.08, -0.96, 0.52], [side * 0.04, -1.08, 0.78]], 0.16, 0.04, 5, 6), darkBark);
      return lg;
    };
    const lL = buildRootLeg(-1, 'leftLeg'); lL.position.set(-0.42, 1.08, 0);
    const lR = buildRootLeg(1, 'rightLeg');  lR.position.set(0.42, 1.08, 0);
    rig.body.add(lL, lR); rig.leftLeg = lL; rig.rightLeg = lR;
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

  // 378: Water Elemental — REBUILT SURGING OCEAN WAVE COLOSSUS: crashing wave-crest arms with sea-foam caps, flowing undulating liquid skirt mapped to rig.tail & rig.tentacles, swirling foam vortex & live wave ripple!
  M["Water Elemental"] = (K) => {
    const rig = K.createRig("Water Elemental");
    const water = K.mat(0x1c7cb8, { rough: 0.08, metal: 0.22, transparent: true, opacity: 0.78, emissive: 0x0c446c, emissiveIntensity: 0.42, tex: 'none' });
    const deepWater = K.mat(0x105488, { rough: 0.12, metal: 0.18, transparent: true, opacity: 0.88, emissive: 0x083052, emissiveIntensity: 0.35, tex: 'none' });
    const foam = K.mat(0xe4f8ff, { rough: 0.20, transparent: true, opacity: 0.86, emissive: 0x77ddff, emissiveIntensity: 0.56, tex: 'none' });
    foam.depthWrite = false;
    const eyeM = K.mat(0xb8ffff, { emissive: 0x66eeff, emissiveIntensity: 1.35, tex: 'none' });

    // Smooth continuous arching surging wave torso (dense vertical profile eliminates horizontal refraction seam!)
    const waveBody = K.lathe([
      [0.98, 0.08], [0.84, 0.36], [0.70, 0.68], [0.60, 1.02],
      [0.64, 1.36], [0.73, 1.68], [0.68, 1.96], [0.46, 2.18], [0.01, 2.30]
    ], 14, { pleats: 6, pleatAmp: 0.08, bendZ: 0.16 });
    K.add(rig.body, waveBody, water);

    // Swirling churning foam collar & rising ocean spiral ribbons around the base (animated in onUpdate!)
    const foamCollar = K.grp('waterFoamRing'); foamCollar.position.set(0, 0.16, 0);
    K.add(foamCollar, K.G.torus(0.98, 0.16, 6, 16), foam, [0, 0, 0], [Math.PI / 2, 0, 0]);
    for (let i = 0; i < 3; i++) {
      const ang = (i / 3) * Math.PI * 2;
      K.add(foamCollar, K.taperTube([
        [Math.cos(ang) * 0.88, 0.04, Math.sin(ang) * 0.88],
        [Math.cos(ang + 1.0) * 0.78, 0.98, Math.sin(ang + 1.0) * 0.78],
        [Math.cos(ang + 2.0) * 0.62, 1.78, Math.sin(ang + 2.0) * 0.62]
      ], 0.12, 0.025, 5, 9), foam);
    }
    rig.body.add(foamCollar); rig.animatedParts.push(foamCollar);

    // Flowing undulating liquid wave-skirt mapped to rig.tentacles (6 curling foaming surge-fronds around the base!)
    for (let i = 0; i < 6; i++) {
      const ang = (i / 6) * Math.PI * 2 + 0.3;
      const ca = Math.cos(ang), sa = Math.sin(ang);
      const frond = K.makeCurvedTentacle([
        [0, 0, 0],
        [ca * 0.42, -0.14, sa * 0.42],
        [ca * 0.82, -0.34, sa * 0.82],
        [ca * 1.06, -0.22, sa * 1.06]
      ], 0.19, 0.045, i % 2 === 0 ? deepWater : water, { tip: 'fin', tipMat: foam, name: 'waveSkirt_' + i });
      frond.position.set(ca * 0.56, 0.48, sa * 0.56);
      rig.body.add(frond); rig.tentacles.push(frond);
    }

    // Surging trailing back-wave mapped to rig.tail (continuous rhythmic undulation in idle!)
    const wakeTail = K.makeChain(4, 0.36, 0.08, 0.36, deepWater, { dir: [0, -0.16, -1], spines: true, spineMat: foam, tip: 'fin', tipMat: foam, name: 'tail' });
    wakeTail.position.set(0, 0.56, -0.52);
    rig.body.add(wakeTail); rig.tail = wakeTail;

    // Curling foam-crested ocean visage
    const head = K.grp('head'); head.position.set(0, 2.38, 0.24);
    K.add(head, K.sculptedSphere(0.38, 10, 8, 'organic', 0.12), water, [0, 0, 0]);
    for (let i = -1; i <= 1; i++) {
      K.add(head, K.G.featherBlade(), foam, [i * 0.16, 0.32, -0.06], [-0.55, Math.PI / 2, i * 0.22], [0.52, 0.78 - Math.abs(i) * 0.14, 0.45]);
    }
    K.addDetailedEye(head, 0.088, eyeM, [-0.15, 0.06, 0.30], { noPupil: true, noSocket: true, lean: true });
    K.addDetailedEye(head, 0.088, eyeM, [0.15, 0.06, 0.30], { noPupil: true, noSocket: true, lean: true });
    rig.body.add(head); rig.head = head;

    // Crashing curling wave-crest arms capped with bright white sea-foam (rig.leftArm / rig.rightArm!)
    const buildWaveArm = (side, name) => {
      const a = K.makeCurvedTentacle([
        [0, 0, 0], [side * 0.46, 0.14, 0.22], [side * 0.92, -0.06, 0.58], [side * 1.12, -0.34, 0.88]
      ], 0.26, 0.09, water, { rings: 3, name });
      // White sea-foam crest curling over the top of each crashing wave arm!
      K.add(a, K.taperTube([[side * 0.24, 0.22, 0.14], [side * 0.76, 0.14, 0.48], [side * 1.16, -0.18, 0.92]], 0.13, 0.03, 5, 7), foam);
      K.add(a, K.G.featherBlade(), foam, [side * 1.12, -0.26, 0.88], [0.6, side * 0.4, 0], [0.55, 0.72, 0.45]);
      return a;
    };
    const aL = buildWaveArm(-1, 'leftArm'); aL.position.set(-0.66, 1.84, 0.08);
    const aR = buildWaveArm(1, 'rightArm');  aR.position.set(0.66, 1.84, 0.08);
    rig.body.add(aL, aR); rig.leftArm = aL; rig.rightArm = aR;

    // Live swirling foam currents + gentle rhythmic wave undulation!
    rig.onUpdate = (t) => {
      foamCollar.rotation.y = t * 1.75;
      foamCollar.position.y = 0.16 + Math.sin(t * 3.2) * 0.07;
      foamCollar.scale.set(1.0 + Math.sin(t * 2.8) * 0.06, 1.0 + Math.cos(t * 3.4) * 0.08, 1.0 + Math.sin(t * 2.8) * 0.06);
      foam.emissiveIntensity = 0.52 + Math.sin(t * 4.5) * 0.16;
    };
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
    const haloGrp = K.grp('wispHalo'); haloGrp.position.set(0, 0.55, 0);
    K.add(haloGrp, K.G.sphere(0.55, 10, 8), halo, [0, 0, 0]);
    rig.body.add(haloGrp); rig.animatedParts.push(haloGrp);
    for (let i = 0; i < 4; i++) {
      const ang = (i / 4) * Math.PI * 2;
      const w = K.makeCurvedTentacle([[0, 0, 0], [Math.cos(ang) * 0.14, -0.26, Math.sin(ang) * 0.14], [Math.cos(ang + 0.5) * 0.20, -0.58, Math.sin(ang + 0.5) * 0.20]], 0.075, 0.015, halo, { name: 'wispTail_' + i });
      w.position.set(Math.cos(ang) * 0.20, 0.42, Math.sin(ang) * 0.20);
      rig.body.add(w); rig.tentacles.push(w);
    }
    rig.onUpdate = (t) => {
      const p = 0.92 + Math.sin(t * 5.2) * 0.14;
      haloGrp.scale.setScalar(p);
      core.emissiveIntensity = 1.45 + Math.sin(t * 7.5) * 0.35;
    };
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

  // 396: Xorn — REBUILT ICONIC tri-symmetrical rocky earth elemental FACING +Z CAMERA: central rocky eye + flanking side eyes, 3 muscular clawed stone arms, 3 stubby legs & gaping toothed vertical maw crowning the top!
  M["Xorn"] = (K) => {
    const rig = K.createRig("Xorn");
    const stone = K.mat(0x7c6d56, { rough: 0.94, tex: 'stone', flat: true });
    const crust = K.mat(0x4e4334, { rough: 0.95, tex: 'stone', flat: true });
    const gullet = K.mat(0x180a0c, { rough: 0.72, tex: 'none' });
    const eyeM = K.mat(0xffbb18, { emissive: 0xdd7700, emissiveIntensity: 1.05, tex: 'none' });
    const toothM = K.mat(0xe6dcc4, { rough: 0.32, tex: 'bone' });

    // Squat craggy faceted granite boulder torso with rocky rib plates
    const barrel = K.lathe([[0.64, 0.34], [0.80, 0.68], [0.84, 1.08], [0.72, 1.46], [0.46, 1.56]], 9, { pleats: 3, pleatAmp: 0.08 });
    K.add(rig.body, barrel, stone);
    for (let i = 0; i < 3; i++) {
      const ang = (i / 3) * Math.PI * 2;
      K.add(rig.body, K.G.craggyRock(0.32), crust, [Math.sin(ang) * 0.68, 0.78, Math.cos(ang) * 0.68], [0.2, ang, 0], [1.1, 0.75, 0.65]);
    }

    // Iconic gaping toothed TOP MAW tilted 14 deg toward +Z so teeth & dark gullet read unmistakably from front & 3/4!
    const head = K.grp('head'); head.position.set(0, 1.52, 0.02);
    const mawPose = K.grp('mawPose'); mawPose.rotation.x = 0.24; head.add(mawPose);
    K.add(mawPose, K.G.torus(0.46, 0.13, 6, 12), crust, [0, 0, 0], [Math.PI / 2, 0, 0]);
    K.add(mawPose, K.G.cyl(0.40, 0.32, 0.22, 10), gullet, [0, -0.04, 0]);
    for (let i = 0; i < 9; i++) {
      const ang = (i / 9) * Math.PI * 2;
      // Sharp rocky teeth angled inward around the circular top maw!
      K.add(mawPose, K.G.cone(0.068, 0.28, 4), toothM,
        [Math.sin(ang) * 0.37, 0.14, Math.cos(ang) * 0.37],
        [-Math.cos(ang) * 0.32, 0, Math.sin(ang) * 0.32]);
    }
    rig.body.add(head); rig.head = head;

    // Exact 3-fold symmetry oriented squarely to +Z camera:
    // Eye 0 at 0 deg (+Z front center!), Eyes 1 & 2 at +/-120 deg; each recessed under a craggy stone brow!
    for (let i = 0; i < 3; i++) {
      const ang = (i / 3) * Math.PI * 2; // 0 = +Z front!
      const sx = Math.sin(ang), sz = Math.cos(ang);
      K.addDetailedEye(rig.body, 0.135, eyeM, [sx * 0.76, 1.12, sz * 0.76], {
        slit: true, rotY: ang, hoodMat: crust, socketMat: crust
      });
      // Sculpted rocky stone brow ridge over each eye
      K.add(rig.body, K.G.box(0.36, 0.08, 0.14), crust, [sx * 0.78, 1.25, sz * 0.78], [0.15, ang, 0]);
      // 3 stubby clawed granite legs spaced cleanly at 0 deg & +/-120 deg
      const leg = K.makeLimb(0.56, 0.20, 0.15, crust, { end: 'claw', clawMat: stone, name: 'xLeg_' + i });
      leg.position.set(sx * 0.56, 0.54, sz * 0.56);
      leg.rotation.y = ang;
      rig.body.add(leg);
      if (i === 1) rig.leftLeg = leg; else if (i === 2) rig.rightLeg = leg; else rig.extraLegs.push(leg);
    }

    // 3 muscular clawed stone arms staggered between the eyes: front-left (-60 deg), front-right (+60 deg) & rear (180 deg)!
    const armAngles = [-Math.PI / 3, Math.PI / 3, Math.PI];
    armAngles.forEach((ang, idx) => {
      const sx = Math.sin(ang), sz = Math.cos(ang);
      const arm = K.makeLimb(0.96, 0.18, 0.13, stone, {
        end: 'claw', clawMat: crust,
        restRot: [0.18, ang, idx === 0 ? 0.34 : (idx === 1 ? -0.34 : 0)],
        name: idx === 0 ? 'leftArm' : (idx === 1 ? 'rightArm' : 'xArm_back')
      });
      arm.position.set(sx * 0.74, 1.24, sz * 0.74);
      K.add(arm.userData.poseGroup, K.G.craggyRock(0.22), crust, [0, 0.06, 0]);
      rig.body.add(arm);
      if (idx === 0) rig.leftArm = arm;
      else if (idx === 1) rig.rightArm = arm;
      else rig.extraArms.push(arm);
    });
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

  // 407: Beholder Zombie — sculpted decaying gray-violet rotting beholder orb with anchored wound socket, proud cataract eye & drooping curved eyestalks
  M["Beholder Zombie"] = (K) => {
    const rig = K.createRig("Beholder Zombie");
    const rot = K.mat(0x5c5664, { rough: 0.80, tex: 'hide' });
    const wound = K.mat(0x561a24, { rough: 0.42, tex: 'hide' });
    const bone = K.mat(0xd8ceb4, { rough: 0.52, tex: 'bone' });
    const milky = K.mat(0xc8dca8, { emissive: 0x558844, emissiveIntensity: 0.72, rough: 0.14, tex: 'none' });
    rig.floating = true; rig.flyHeight = 0.70;
    K.add(rig.body, K.sculptedSphere(0.88, 12, 9, 'craggy', 0.09), rot, [0, 0.94, 0], [0, 0, 0.14]);
    K.add(rig.body, K.G.craggyRock(0.40), wound, [-0.52, 1.12, 0.42]);
    // Anchored ragged orbital socket on rig.body so rotating eye never clips!
    K.add(rig.body, K.G.torus(0.37, 0.095, 6, 14), wound, [0, 0.98, 0.78]);
    const head = K.grp('head'); head.position.set(0, 0.98, 0.84);
    K.addDetailedEye(head, 0.33, milky, [0, 0, 0], { scleraMat: bone, noSocket: true, slit: true });
    rig.body.add(head); rig.head = head;
    const jaw = K.grp('jaw'); jaw.position.set(0, 0.48, 0.56);
    K.add(jaw, K.G.torus(0.36, 0.09, 6, 12, Math.PI), rot, [0, -0.06, 0.12], [Math.PI / 2, 0, Math.PI - 0.12]);
    K.addToothRow(rig.body, { upper: true, mode: 'arch', count: 7, width: 0.68, zFront: 0.86, zCurve: 0.12, gumY: 0.60, len: 0.20, radius: 0.046, toothMat: bone });
    K.addToothRow(jaw, { upper: false, mode: 'arch', count: 5, interlock: true, width: 0.60, zFront: 0.26, zCurve: 0.10, gumY: 0.02, len: 0.17, radius: 0.042, toothMat: bone });
    rig.body.add(jaw); rig.jaw = jaw;
    for (let i = 0; i < 8; i++) {
      const ang = (i / 8) * Math.PI * 2;
      const ca = Math.cos(ang), sa = Math.sin(ang);
      const droop = i % 3 === 0 ? -0.35 : 0.44;
      const es = K.grp('bzEye_' + i);
      es.position.set(ca * 0.54, 1.45, sa * 0.46);
      const pts = [[0, -0.05, 0], [ca * 0.30, 0.30 + droop * 0.3, sa * 0.24], [ca * 0.62, 0.22 + droop * 0.65, sa * 0.52]];
      K.add(es, K.taperTube(pts, 0.072, 0.036, 6, 7, { rings: 3, ringAmp: 0.08 }), rot);
      K.addDetailedEye(es, 0.09, i % 2 === 0 ? milky : K.mat(0x88ff44, { emissive: 0x55cc22, emissiveIntensity: 0.9, tex: 'none' }), pts[2], { scleraMat: bone, socketMat: wound, slit: true, lean: true });
      rig.body.add(es); rig.eyestalks.push(es);
    }
    return K.finalize(rig, "Large");
  };

})(window);
