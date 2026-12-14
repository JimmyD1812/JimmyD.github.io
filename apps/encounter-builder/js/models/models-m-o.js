/* ============================================================================
   Procedural 3D Monster Models: M – O (49 Monsters, #222–#270)
   Every monster has its own individually specified silhouette & anatomy.
   ============================================================================ */
(function (global) {
  'use strict';
  const M = global.MONSTER_MODELS = global.MONSTER_MODELS || {};

  // 222: Mage Apprentice — young robed wizard student carrying a spellbook & glowing arcane wand
  M["Mage Apprentice"] = (K) => K.buildHumanoid({
    name: "Mage Apprentice", size: "Medium", skinColor: 0xd0a88a, armorColor: 0x324672, clothColor: 0x263862,
    accentColor: 0x77ccff, eyeColor: 0x55aaff, hairColor: 0x5c3e26, lowerBody: "robe",
    rightWeapon: "wand", weaponColor: 0x66ccff, weaponGlow: 0x3388ff, leftWeapon: "tome", leftWeaponColor: 0x6a3c22,
    width: 0.90, heightMul: 0.96
  });

  // 223: Mage — classic pointed-hat spellcaster in indigo starry robes with rune staff & floating fire orb
  M["Mage"] = (K) => K.buildHumanoid({
    name: "Mage", size: "Medium", helm: "wizardHat", helmColor: 0x283468, skinColor: 0xc8a082,
    armorColor: 0x263262, clothColor: 0x1e2854, accentColor: 0xe6b842, eyeColor: 0x88ccff,
    beardColor: 0x9c9898, lowerBody: "robe", cape: true,
    rightWeapon: "staff", weaponColor: 0xff8833, weaponGlow: 0xff5510, leftWeapon: "orb", leftWeaponColor: 0x66ccff, leftWeaponGlow: 0x3388ff,
    width: 0.96, heightMul: 1.04
  });

  // 224: Archmage — levitating high-collared grand sorcerer in regal violet-gold mantle with twin orbiting rune rings
  M["Archmage"] = (K) => K.buildHumanoid({
    name: "Archmage", size: "Medium", helm: "crown", helmColor: 0xf2c648, skinColor: 0xc6a088,
    armorColor: 0x3e1c5c, clothColor: 0x2c1244, accentColor: 0xf4cc50, eyeColor: 0xcc88ff,
    beardColor: 0xe8ecf4, lowerBody: "robe", cape: true, collar: true, pauldrons: true,
    rightWeapon: "staff", weaponColor: 0xdd77ff, weaponGlow: 0xaa33ff, leftWeapon: "tome", leftWeaponColor: 0x5c1a78,
    floating: true, flyHeight: 0.32, width: 1.04, heightMul: 1.12,
    extraFn: (rig, torso) => {
      K.add(torso, K.G.torus(0.75, 0.028, 6, 22), K.mat(0xdd88ff, { emissive: 0xaa44ff, emissiveIntensity: 1.0 }), [0, 0.85, -0.15]);
    }
  });

  // 225: Magmin — stocky squat crackling lava-crusted fire sprite with glowing magma fissures & flame crest
  M["Magmin"] = (K) => K.buildHumanoid({
    name: "Magmin", size: "Small", skinColor: 0x38201c, skinEmissive: 0xcc3808, armorColor: 0x2a1816,
    clothColor: 0xff5510, accentColor: 0xffaa22, eyeColor: 0xffee55, headFlame: 0xff6614,
    bellyBulge: true, bareArms: true, armEnd: "claw", width: 1.18, heightMul: 0.72
  });

  // 226: Manes — pathetic pale-green bloated abyssal larva-imp crawling forward with jagged claws
  M["Manes"] = (K) => K.buildHumanoid({
    name: "Manes", size: "Small", skinColor: 0x828c74, armorColor: 0x747c68, clothColor: 0x525848,
    accentColor: 0x9c3834, eyeColor: 0xff3322, hunch: 0.36, bellyBulge: true, bareArms: true,
    armEnd: "claw", footEnd: "claw", width: 1.14, heightMul: 0.72
  });

  // 227: Manes Vaporspawn — swollen toxic-green abyssal mutant oozing billowing poison-vapor clouds from back vents
  M["Manes Vaporspawn"] = (K) => K.buildHumanoid({
    name: "Manes Vaporspawn", size: "Medium", skinColor: 0x4c7c48, skinEmissive: 0x226618,
    armorColor: 0x3c643a, clothColor: 0x2c482c, accentColor: 0x88ff44, eyeColor: 0xccff22,
    hunch: 0.30, bellyBulge: true, bareArms: true, armEnd: "claw", width: 1.24, heightMul: 0.90,
    extraFn: (rig, torso) => {
      const gas = K.mat(0x77ee33, { transparent: true, opacity: 0.52, emissive: 0x44bb11, emissiveIntensity: 0.65 });
      for (let i = 0; i < 4; i++) {
        K.add(torso, K.G.sphere(0.24 + (i % 2) * 0.08, 8, 6), gas, [(i - 1.5) * 0.25, 0.75 + (i % 2) * 0.2, -0.22]);
      }
    }
  });

  // 228: Manticore — ICONIC winged lion with snarling human-fanged mane face, bat wings & spiked mace tail!
  M["Manticore"] = (K) => K.buildQuadruped({
    name: "Manticore", size: "Large", skinColor: 0xb47438, accentColor: 0x5c3018, eyeColor: 0xffaa18,
    width: 1.06, length: 1.72, legLen: 0.92, footEnd: "paw", hornStyle: "mane", snoutLen: 0.56,
    wings: "bat", wingSpan: 2.55, wingColor: 0x6c281c, tailSegs: 6, tailUp: true, tailTip: "spikes"
  });

  // 229: Marid — massive regal turquoise water-genie rising from an animated surging wave-and-foam vortex with coral crown & gleaming trident (no football-pad shoulders!)
  M["Marid"] = (K) => K.buildHumanoid({
    name: "Marid", size: "Large", faceStyle: "giant", helm: "crown", helmColor: 0xe6c852, skinColor: 0x368aa4,
    armorColor: 0x226882, clothColor: 0x1a4c64, accentColor: 0x66ffee, eyeColor: 0x88ffff,
    lowerBody: "genieVortex", vortexColor: 0x1a6894, vortexGlow: 0x88f4ff, flyHeight: 0.48,
    beardColor: 0xd8f4fc, bareChest: true, bareArms: true,
    rightWeapon: "trident", weaponColor: 0x77eeff, weaponGlow: 0x22bbdd, weaponScale: 1.2, width: 1.24, heightMul: 1.18
  });

  // 230: Marilith — ICONIC SIX-ARMED demon warlord with giant emerald serpent lower body & SIX gleaming scimitars!
  M["Marilith"] = (K) => K.buildHumanoid({
    name: "Marilith", size: "Large", lowerBody: "serpent", serpentMat: K.mat(0x286a42, { rough: 0.42, metal: 0.15 }),
    skinColor: 0xb88878, armorColor: 0x7a1c28, clothColor: 0x52121c, accentColor: 0xe6b842, eyeColor: 0xffcc22,
    hairColor: 0x1c141c, helm: "crown", helmColor: 0xe6b842, bareArms: true,
    extraArmPairs: 2, extraWeapon: "scimitar", rightWeapon: "scimitar", leftWeapon: "scimitar",
    weaponColor: 0xd8e0ea, tailSpines: true, width: 1.08, heightMul: 1.15
  });

  // 231: Medusa — ICONIC snake-haired cursed gorgon with writhing viper crown, scaled tunic & poisoned bow/blade
  M["Medusa"] = (K) => K.buildHumanoid({
    name: "Medusa", size: "Medium", snakeHair: true, snakeColor: 0x387434,
    skinColor: 0x7a9668, armorColor: 0x4a382c, clothColor: 0x622434, accentColor: 0xd8b044, eyeColor: 0x99ff33,
    lowerBody: "robe", rightWeapon: "bow", leftWeapon: "dagger", weaponColor: 0x66dd33, weaponGlow: 0x44aa11,
    width: 0.92, heightMul: 1.04
  });

  // 232-237: ALL SIX MEPHITS (Each with unique silhouette: wings, horns, head crest, and elemental body features!)
  M["Dust Mephit"] = (K) => K.buildHumanoid({
    name: "Dust Mephit", size: "Small", skinColor: 0x9e8c72, armorColor: 0x84745c, clothColor: 0x6c5e48,
    accentColor: 0xc8b89c, eyeColor: 0xffee66, ears: "pointed", hunch: 0.25, bareArms: true, armEnd: "claw",
    wings: "bat", wingSpan: 1.55, wingColor: 0x7c6e58, floating: true, flyHeight: 0.52, width: 0.86, heightMul: 0.80
  });
  M["Ice Mephit"] = (K) => K.buildHumanoid({
    name: "Ice Mephit", size: "Small", skinColor: 0x88d4f0, skinRough: 0.18, armorColor: 0x62b8dc,
    clothColor: 0x4498c0, accentColor: 0xd8f8ff, eyeColor: 0x44ffff, horns: true, hornScale: 1.1, hornColor: 0xc8f4ff,
    bareArms: true, armEnd: "claw", wings: "energy", wingSpan: 1.68, wingColor: 0x99eeff, wingGlow: 0x44bbff,
    floating: true, flyHeight: 0.55, width: 0.84, heightMul: 0.82
  });
  M["Magma Mephit"] = (K) => K.buildHumanoid({
    name: "Magma Mephit", size: "Small", skinColor: 0x44221c, skinEmissive: 0xcc3308, armorColor: 0x321814,
    clothColor: 0xff5510, accentColor: 0xffaa22, eyeColor: 0xffee44, headFlame: 0xff5510, bellyBulge: true,
    bareArms: true, armEnd: "claw", wings: "bat", wingSpan: 1.48, wingColor: 0xaa2810, wingGlow: 0xff4400,
    floating: true, flyHeight: 0.45, width: 1.06, heightMul: 0.76
  });
  M["Mud Mephit"] = (K) => K.buildHumanoid({
    name: "Mud Mephit", size: "Small", skinColor: 0x5c442c, skinRough: 0.32, armorColor: 0x4a3622,
    clothColor: 0x3c2c1a, accentColor: 0x7a5c3c, eyeColor: 0xddcc44, bellyBulge: true, hunch: 0.34,
    bareArms: true, armEnd: "claw", wings: "bat", wingSpan: 1.32, wingColor: 0x4c3824,
    floating: true, flyHeight: 0.32, width: 1.16, heightMul: 0.72
  });
  M["Smoke Mephit"] = (K) => K.buildHumanoid({
    name: "Smoke Mephit", size: "Small", ghostly: true, lowerBody: "ghostTail", flyHeight: 0.58,
    skinColor: 0x46484e, skinEmissive: 0x331810, armorColor: 0x34363c, clothColor: 0x26282e, accentColor: 0xff6622,
    eyeColor: 0xff6618, horns: true, hornScale: 0.8, bareArms: true, armEnd: "claw",
    wings: "energy", wingSpan: 1.65, wingColor: 0x3c3e44, width: 0.88, heightMul: 0.82
  });
  M["Steam Mephit"] = (K) => K.buildHumanoid({
    name: "Steam Mephit", size: "Small", ghostly: true, skinColor: 0xd4e4ee, skinEmissive: 0x7799aa,
    armorColor: 0xb8ccd8, clothColor: 0x98b0be, accentColor: 0xffffff, eyeColor: 0xff8844,
    bareArms: true, armEnd: "claw", wings: "insect", wingSpan: 1.72, wingColor: 0xe6f4fc,
    floating: true, flyHeight: 0.62, width: 0.90, heightMul: 0.82
  });

  // 238: Merfolk Skirmisher — sea-green scaled mer-warrior with finned fish tail, shell pauldrons & ocean spear
  M["Merfolk Skirmisher"] = (K) => K.buildHumanoid({
    name: "Merfolk Skirmisher", size: "Medium", lowerBody: "serpent", serpentMat: K.mat(0x288488, { rough: 0.35, metal: 0.2 }),
    skinColor: 0x62a8a4, armorColor: 0x2c6872, clothColor: 0x1e4c58, accentColor: 0x88eedd, eyeColor: 0x66ffee,
    hairColor: 0x1e5c52, bareArms: true, rightWeapon: "spear", weaponColor: 0x77e8ee, tailSpines: true,
    floating: true, flyHeight: 0.25, width: 0.92, heightMul: 1.02
  });

  // 239: Merfolk Wavebender — crowned aquatic storm-caster with coral halo, swirling wave aura & lightning trident
  M["Merfolk Wavebender"] = (K) => K.buildHumanoid({
    name: "Merfolk Wavebender", size: "Medium", lowerBody: "serpent", serpentMat: K.mat(0x1e6488, { rough: 0.3, metal: 0.3 }),
    skinColor: 0x529ab4, armorColor: 0x26547a, clothColor: 0x183c5c, accentColor: 0x66e8ff, eyeColor: 0x88ffff,
    helm: "crown", helmColor: 0x55ddff, cape: true,
    rightWeapon: "trident", weaponColor: 0x66e8ff, weaponGlow: 0x22aaff, leftWeapon: "orb", leftWeaponColor: 0x44ccff, leftWeaponGlow: 0x1188ff,
    floating: true, flyHeight: 0.35, width: 0.98, heightMul: 1.08
  });

  // 240: Merrow — monstrous hulking abyssal deep-sea merfolk with shark-toothed jaw, clawed fins & barbed harpoon
  M["Merrow"] = (K) => K.buildHumanoid({
    name: "Merrow", size: "Large", lowerBody: "serpent", serpentMat: K.mat(0x265448, { rough: 0.48 }),
    headType: "beast", hornStyle: "bronzeFrill", snoutLen: 0.65,
    skinColor: 0x386a5a, armorColor: 0x2c483e, clothColor: 0x1c322c, accentColor: 0x78b498, eyeColor: 0xffaa22,
    bareArms: true, armEnd: "claw", rightWeapon: "harpoon", tailSpines: true, width: 1.32, heightMul: 1.12
  });

  // 241: Mezzoloth — armored beetle-insectoid fiend soldier with four compound eyes, heavy shell & glowing trident
  M["Mezzoloth"] = (K) => K.buildHumanoid({
    name: "Mezzoloth", size: "Medium", skinColor: 0x423834, skinRough: 0.35, skinMetal: 0.3,
    armorColor: 0x5a4838, armorMetal: 0.45, clothColor: 0x32261e, accentColor: 0xd85522, eyeColor: 0xff3322,
    armEnd: "claw", footEnd: "claw", pauldrons: true, rightWeapon: "trident", weaponColor: 0x9aa2aa, width: 1.18, heightMul: 1.04,
    extraFn: (rig, torso, ctx) => {
      // Iconic armored insect carapace + 4 glowing red beetle eyes
      K.add(torso, K.G.sphere(0.45, 9, 7), ctx.armor, [0, 0.45, -0.22], null, [1.1, 1.1, 0.72]);
      K.add(rig.head, K.G.sphere(0.045, 6, 5), ctx.eyeM, [-0.14, 0.22, 0.25]);
      K.add(rig.head, K.G.sphere(0.045, 6, 5), ctx.eyeM, [0.14, 0.22, 0.25]);
    }
  });

  // 242: Mimic — ICONIC iron-bound oak chest with properly hinged upward-opening lid (positive rig.jaw.rotation.x opens UPWARD/BACKWARD!), woodgrain, interlocking teeth, peering eyes & sticky purple tongue!
  M["Mimic"] = (K) => {
    const rig = K.createRig("Mimic");
    const wood = K.mat(0x6e4420, { rough: 0.78, tex: 'wood', bumpScale: 0.05 });
    const iron = K.mat(0x363b42, { metal: 0.88, rough: 0.28, tex: 'metal' });
    const brass = K.mat(0xd4a43c, { metal: 0.88, rough: 0.24, tex: 'metal' });
    const gum = K.mat(0x661624, { rough: 0.24, tex: 'hide' });
    const toothM = K.mat(0xf5eedc, { rough: 0.24, tex: 'bone' });
    const tongueM = K.mat(0x5c1628, { rough: 0.16, metal: 0.08, tex: 'hide', bumpScale: 0.032 });
    const tongueGrooveM = K.mat(0x3a0c18, { rough: 0.20, tex: 'none' });
    const eyeM = K.mat(0xffee22, { emissive: 0xffbb00, emissiveIntensity: 1.05, rough: 0.10, tex: 'none' });

    // Lower oak chest box with iron strapping, corner rivets, brass lockplate & gaping lower gums/teeth
    K.add(rig.body, K.G.box(1.46, 0.66, 1.02), wood, [0, 0.34, 0]);
    K.add(rig.body, K.G.box(1.52, 0.11, 1.08), iron, [0, 0.08, 0]);
    K.add(rig.body, K.G.box(1.52, 0.10, 1.08), iron, [0, 0.62, 0]);
    for (const sx of [-0.66, -0.22, 0.22, 0.66]) {
      K.add(rig.body, K.G.box(0.09, 0.68, 1.08), iron, [sx, 0.34, 0]);
    }
    // Ornate brass lockplate & keyhole on front
    K.add(rig.body, K.G.box(0.24, 0.28, 0.06), brass, [0, 0.44, 0.54]);
    K.add(rig.body, K.G.box(1.34, 0.10, 0.90), gum, [0, 0.66, 0]);
    K.addToothRow(rig.body, { upper: false, mode: 'arch', count: 7, width: 1.20, zFront: 0.46, zCurve: 0.04, gumY: 0.68, len: 0.22, radius: 0.052, toothMat: toothM });
    // Rear iron hinge knuckles
    for (const sx of [-0.46, 0.46]) {
      K.add(rig.body, K.G.cyl(0.075, 0.075, 0.20, 7), iron, [sx, 0.66, -0.50], [0, 0, Math.PI / 2]);
    }

    // CORRECTLY ORIENTED HINGED LID:
    // hingeFlip (rotZ = PI) maps positive rig.jaw.rotation.x (+0.06..0.18 idle, +0.95 bite) to UPWARD/BACKWARD opening!
    // lidPose (rotZ = PI) restores right-side-up geometry so lid sits flush closed at jaw.rotation.x = 0 and opens cleanly upward!
    const hingeFlip = K.grp('mimic_hinge_flip');
    hingeFlip.position.set(0, 0.66, -0.50);
    hingeFlip.rotation.z = Math.PI;

    const jaw = K.grp('jaw'); // Rest rotation (0,0,0) = closed; +X opens UPWARD/BACKWARD!
    hingeFlip.add(jaw);

    const lidPose = K.grp('lid_pose');
    lidPose.rotation.set(-0.24, 0, Math.PI); // Rests slightly ajar (~14 deg upward) so eyes/teeth peek out even at idle 0.06!
    jaw.add(lidPose);

    K.add(lidPose, K.G.cyl(0.51, 0.51, 1.46, 12, 1, false, 0, Math.PI), wood, [0, 0, 0.50], [0, 0, Math.PI / 2]);
    K.add(lidPose, K.G.box(1.36, 0.06, 0.92), gum, [0, 0.02, 0.50]);
    for (const sx of [-0.66, -0.22, 0.22, 0.66]) {
      K.add(lidPose, K.G.torus(0.515, 0.044, 5, 13, Math.PI), iron, [sx, 0, 0.50], [0, Math.PI / 2, 0]);
    }
    K.addToothRow(lidPose, { upper: true, mode: 'arch', count: 6, interlock: true, width: 1.16, zFront: 0.95, zCurve: 0.04, gumY: 0.02, len: 0.22, radius: 0.052, toothMat: toothM });
    for (const ex of [-0.40, -0.14, 0.14, 0.40]) {
      K.addDetailedEye(lidPose, 0.088, eyeM, [ex, 0.24, 0.96], { slit: true, lean: true });
    }
    rig.body.add(hingeFlip);
    rig.jaw = jaw;

    // Independent peering inner-maw eye node for rig.head (never conflicts with rig.jaw!)
    const head = K.grp('head');
    head.position.set(0, 0.72, 0.15);
    K.addDetailedEye(head, 0.075, eyeM, [-0.18, 0.04, 0.24], { slit: true, lean: true });
    K.addDetailedEye(head, 0.075, eyeM, [0.18, 0.04, 0.24], { slit: true, lean: true });
    rig.body.add(head);
    rig.head = head;

    // Flattened ribbon-tapered dark crimson-plum wet textured tongue dipping cleanly out of the lower mouth (clears all 4 yellow lid eyes!)
    const tongue = K.grp('tongue');
    tongue.position.set(0, 0.58, 0.28);
    const tPts = [[0, 0, 0], [0.02, -0.06, 0.28], [-0.14, -0.22, 0.56], [0.06, -0.36, 0.68], [0.16, -0.32, 0.74]];
    K.add(tongue, K.taperTube(tPts, 0.16, 0.022, 8, 10, { squashY: 0.34 }), tongueM);
    // Subtle dark central dorsal groove along the flattened tongue
    K.add(tongue, K.taperTube([[0, 0.032, 0.04], [0.02, -0.03, 0.28], [-0.13, -0.19, 0.54]], 0.022, 0.008, 4, 6), tongueGrooveM);
    rig.body.add(tongue); rig.tentacles.push(tongue);
    return K.finalize(rig, "Medium");
  };

  // 243: Mind Flayer — ICONIC gaunt mauve-skinned illithid with bulbous octopus head, 4 face tentacles & high-collared dark robe!
  M["Mind Flayer"] = (K) => K.buildHumanoid({
    name: "Mind Flayer", size: "Medium", tentacleFace: true,
    skinColor: 0x8e6c98, armorColor: 0x261a32, clothColor: 0x3a204a, accentColor: 0xb878e6, eyeColor: 0xeeffff,
    lowerBody: "robe", cape: true, collar: true, pauldrons: true, armEnd: "claw",
    width: 0.92, heightMul: 1.12, headScale: 1.14
  });

  // 244: Mind Flayer Arcanist — ornate crowned illithid archmage with floating arcane sigil ring, glowing staff & grimoire
  M["Mind Flayer Arcanist"] = (K) => K.buildHumanoid({
    name: "Mind Flayer Arcanist", size: "Medium", tentacleFace: true, helm: "crown", helmColor: 0xd8a842,
    skinColor: 0x7c5894, armorColor: 0x201436, clothColor: 0x481a62, accentColor: 0xe6b848, eyeColor: 0x66e8ff,
    lowerBody: "robe", cape: true, collar: true, pauldrons: true,
    rightWeapon: "staff", weaponColor: 0xd855ff, weaponGlow: 0xaa22ee, leftWeapon: "tome", leftWeaponColor: 0x521c68,
    floating: true, flyHeight: 0.28, width: 0.96, heightMul: 1.16, headScale: 1.16,
    extraFn: (rig, torso) => {
      K.add(torso, K.G.torus(0.70, 0.025, 6, 20), K.mat(0xcc55ff, { emissive: 0x9922ff, emissiveIntensity: 1.0 }), [0, 0.92, -0.14]);
    }
  });

  // 245: Minotaur of Baphomet — towering muscular bull-headed labyrinth titan with huge sweeping horns, hoofed legs & giant greataxe
  M["Minotaur of Baphomet"] = (K) => K.buildHumanoid({
    name: "Minotaur of Baphomet", size: "Large", headType: "beast", hornStyle: "bull", hornLen: 1.25, hornColor: 0xe4d8be, snoutLen: 0.72,
    skinColor: 0x6c442c, armorColor: 0x4a3222, clothColor: 0x721c18, accentColor: 0xc29842, eyeColor: 0xff4422,
    bareArms: true, footEnd: "hoof", digitigrade: true, pauldrons: true,
    rightWeapon: "greataxe", weaponColor: 0xa2aab4, weaponScale: 1.2, tail: true, tailTip: "none", width: 1.36, heightMul: 1.16
  });

  // 246-250: ALL FIVE MODRONS (ICONIC exact geometric clockwork bodies: 1-sphere, 2-box, 3-pyramid, 4-cube, 5-pentastar!)
  M["Modron Monodrone"] = (K) => {
    const rig = K.createRig("Modron Monodrone");
    const brass = K.mat(0xb88c42, { metal: 0.8, rough: 0.3 });
    const steel = K.mat(0x7c8490, { metal: 0.85, rough: 0.28 });
    const eyeM = K.mat(0x55ddff, { emissive: 0x22aaff, emissiveIntensity: 0.9 });
    rig.floating = true; rig.flyHeight = 0.45;
    K.add(rig.body, K.G.sphere(0.52, 14, 10), brass, [0, 0.85, 0]);
    K.add(rig.body, K.G.sphere(0.18, 9, 7), K.mat(0xf5f0e2), [0, 0.88, 0.44]);
    K.add(rig.body, K.G.sphere(0.09, 7, 6), eyeM, [0, 0.88, 0.58]);
    const wL = K.makeWing('insect', 1.15, 0.55, steel, brass, -1);
    const wR = K.makeWing('insect', 1.15, 0.55, steel, brass, 1);
    wL.position.set(-0.42, 0.95, -0.15); wR.position.set(0.42, 0.95, -0.15);
    rig.body.add(wL, wR); rig.leftWing = wL; rig.rightWing = wR;
    const aL = K.makeLimb(0.52, 0.06, 0.05, steel, { end: 'hand', name: 'leftArm' });
    const aR = K.makeLimb(0.52, 0.06, 0.05, steel, { end: 'hand', name: 'rightArm' });
    aL.position.set(-0.52, 0.85, 0); aR.position.set(0.52, 0.85, 0);
    const lL = K.makeLimb(0.52, 0.06, 0.05, steel, { end: 'boot', name: 'leftLeg' });
    const lR = K.makeLimb(0.52, 0.06, 0.05, steel, { end: 'boot', name: 'rightLeg' });
    lL.position.set(-0.22, 0.42, 0); lR.position.set(0.22, 0.42, 0);
    rig.body.add(aL, aR, lL, lR); rig.leftArm = aL; rig.rightArm = aR; rig.leftLeg = lL; rig.rightLeg = lR; rig.head = rig.body;
    return K.finalize(rig, "Medium");
  };

  M["Modron Duodrone"] = (K) => {
    const rig = K.createRig("Modron Duodrone");
    const copper = K.mat(0xb8723c, { metal: 0.78, rough: 0.32 });
    const steel = K.mat(0x6e7684, { metal: 0.85, rough: 0.28 });
    const eyeM = K.mat(0xffee44, { emissive: 0xffaa11, emissiveIntensity: 0.9 });
    // Boxy rectangular upright slab with 2 eyes
    K.add(rig.body, K.G.box(0.82, 1.05, 0.56), copper, [0, 1.08, 0]);
    K.add(rig.body, K.G.box(0.86, 0.08, 0.60), steel, [0, 1.08, 0]);
    K.add(rig.body, K.G.sphere(0.11, 8, 6), eyeM, [-0.20, 1.28, 0.30]);
    K.add(rig.body, K.G.sphere(0.11, 8, 6), eyeM, [0.20, 1.28, 0.30]);
    const aL = K.makeLimb(0.72, 0.07, 0.055, steel, { end: 'hand', name: 'leftArm' });
    const aR = K.makeLimb(0.72, 0.07, 0.055, steel, { end: 'hand', name: 'rightArm' });
    aL.position.set(-0.48, 1.28, 0); aR.position.set(0.48, 1.28, 0);
    const lL = K.makeLimb(0.62, 0.08, 0.06, steel, { end: 'boot', name: 'leftLeg' });
    const lR = K.makeLimb(0.62, 0.08, 0.06, steel, { end: 'boot', name: 'rightLeg' });
    lL.position.set(-0.24, 0.58, 0); lR.position.set(0.24, 0.58, 0);
    rig.body.add(aL, aR, lL, lR); rig.leftArm = aL; rig.rightArm = aR; rig.leftLeg = lL; rig.rightLeg = lR; rig.head = rig.body;
    return K.finalize(rig, "Medium");
  };

  M["Modron Tridrone"] = (K) => {
    const rig = K.createRig("Modron Tridrone");
    const bronze = K.mat(0xa87c38, { metal: 0.82, rough: 0.3 });
    const steel = K.mat(0x646c7a, { metal: 0.85, rough: 0.28 });
    const eyeM = K.mat(0x55ff88, { emissive: 0x22cc55, emissiveIntensity: 0.9 });
    // 3-sided inverted pyramid with 3 eyes, 3 arms, 3 legs!
    K.add(rig.body, K.G.cone(0.78, 1.15, 3), bronze, [0, 1.12, 0], [Math.PI, 0, 0]);
    for (let i = 0; i < 3; i++) {
      const ang = (i / 3) * Math.PI * 2 + Math.PI / 6;
      K.add(rig.body, K.G.sphere(0.11, 8, 6), eyeM, [Math.cos(ang) * 0.42, 1.28, Math.sin(ang) * 0.42]);
      const arm = K.makeLimb(0.75, 0.07, 0.05, steel, { end: 'hand', name: 'triArm_' + i });
      arm.position.set(Math.cos(ang) * 0.62, 1.38, Math.sin(ang) * 0.62);
      const leg = K.makeLimb(0.65, 0.075, 0.055, steel, { end: 'boot', name: 'triLeg_' + i });
      leg.position.set(Math.cos(ang) * 0.32, 0.62, Math.sin(ang) * 0.32);
      rig.body.add(arm, leg);
      if (i === 0) rig.rightArm = arm; else if (i === 1) rig.leftArm = arm; else rig.extraArms.push(arm);
      rig.extraLegs.push(leg);
    }
    rig.head = rig.body;
    return K.finalize(rig, "Medium");
  };

  M["Modron Quadrone"] = (K) => {
    const rig = K.createRig("Modron Quadrone");
    const brass = K.mat(0xc89a3c, { metal: 0.84, rough: 0.26 });
    const steel = K.mat(0x5a6270, { metal: 0.88, rough: 0.25 });
    const eyeM = K.mat(0x55ddff, { emissive: 0x2299ff, emissiveIntensity: 0.95 });
    rig.floating = true; rig.flyHeight = 0.42;
    // Perfect clockwork cube with 4 arms, 2 wings & gears!
    K.add(rig.body, K.G.box(0.95, 0.95, 0.95), brass, [0, 1.15, 0]);
    K.add(rig.body, K.G.sphere(0.11, 8, 6), eyeM, [-0.22, 1.28, 0.50]);
    K.add(rig.body, K.G.sphere(0.11, 8, 6), eyeM, [0.22, 1.28, 0.50]);
    const wL = K.makeWing('feathered', 1.35, 0.62, steel, brass, -1);
    const wR = K.makeWing('feathered', 1.35, 0.62, steel, brass, 1);
    wL.position.set(-0.48, 1.38, -0.35); wR.position.set(0.48, 1.38, -0.35);
    rig.body.add(wL, wR); rig.leftWing = wL; rig.rightWing = wR;
    for (let p = 0; p < 2; p++) {
      for (const sx of [-1, 1]) {
        const arm = K.makeLimb(0.75, 0.07, 0.05, steel, { end: 'hand', name: `qArm_${p}_${sx}` });
        arm.position.set(sx * 0.54, 1.36 - p * 0.34, 0.12);
        const bw = K.makeWeapon('bow', steel, brass, 0.72);
        bw.position.set(0, -0.72, 0.08);
        arm.add(bw);
        rig.body.add(arm);
        if (p === 0 && sx < 0) rig.leftArm = arm; else if (p === 0 && sx > 0) rig.rightArm = arm; else rig.extraArms.push(arm);
      }
    }
    const lL = K.makeLimb(0.68, 0.08, 0.06, steel, { end: 'boot', name: 'leftLeg' });
    const lR = K.makeLimb(0.68, 0.08, 0.06, steel, { end: 'boot', name: 'rightLeg' });
    lL.position.set(-0.28, 0.68, 0); lR.position.set(0.28, 0.68, 0);
    rig.body.add(lL, lR); rig.leftLeg = lL; rig.rightLeg = lR; rig.head = rig.body;
    return K.finalize(rig, "Medium");
  };

  M["Modron Pentadrone"] = (K) => {
    const rig = K.createRig("Modron Pentadrone");
    const gold = K.mat(0xd4a63e, { metal: 0.88, rough: 0.24 });
    const steel = K.mat(0x4c5464, { metal: 0.9, rough: 0.25 });
    const gasEye = K.mat(0x88ff44, { emissive: 0x55dd22, emissiveIntensity: 1.0 });
    // Iconic 5-sided starfish clockwork prism with 5 limbs radiating in pentagonal symmetry!
    K.add(rig.body, K.G.cyl(0.88, 0.88, 0.42, 5), gold, [0, 1.05, 0]);
    K.add(rig.body, K.G.cyl(0.45, 0.55, 0.52, 5), steel, [0, 1.38, 0]);
    for (let i = 0; i < 5; i++) {
      const ang = (i / 5) * Math.PI * 2;
      K.add(rig.body, K.G.sphere(0.11, 8, 6), gasEye, [Math.cos(ang) * 0.78, 1.12, Math.sin(ang) * 0.78]);
      const arm = K.makeLimb(0.88, 0.09, 0.06, steel, { end: 'claw', clawMat: gold, name: 'pArm_' + i });
      arm.position.set(Math.cos(ang) * 0.78, 1.05, Math.sin(ang) * 0.78);
      arm.rotation.set(Math.sin(ang) * 0.4, 0, -Math.cos(ang) * 0.4);
      rig.body.add(arm); rig.extraArms.push(arm);
      const leg = K.makeLimb(0.82, 0.09, 0.065, steel, { end: 'boot', name: 'pLeg_' + i });
      leg.position.set(Math.cos(ang) * 0.58, 0.82, Math.sin(ang) * 0.58);
      rig.body.add(leg); rig.extraLegs.push(leg);
    }
    rig.head = rig.body;
    return K.finalize(rig, "Large");
  };

  // 251: Mummy — linen-bandage-wrapped shambling undead with glowing yellow eye slits & trailing cloth strips
  M["Mummy"] = (K) => K.buildHumanoid({
    name: "Mummy", size: "Medium", skinColor: 0xcab894, skinRough: 0.94, armorColor: 0xbca882, armorRough: 0.95,
    armorMetal: 0, clothColor: 0x9c8864, accentColor: 0xd8a838, eyeColor: 0xffee33, hunch: 0.14,
    leftArmPose: [-1.1], rightArmPose: [-1.25], width: 1.02, heightMul: 1.04
  });

  // 252: Mummy Lord — regal pharaoh undead lich in gold-and-lapis nemes headdress, burial collar & blazing ankh-staff
  M["Mummy Lord"] = (K) => K.buildHumanoid({
    name: "Mummy Lord", size: "Medium", helm: "crown", helmColor: 0xf0c238, skinColor: 0xbfa880,
    armorColor: 0x1e3c78, armorMetal: 0.65, clothColor: 0x7c1a24, accentColor: 0xf4cc48, eyeColor: 0xffaa22,
    lowerBody: "robe", cape: true, collar: true, pauldrons: true,
    rightWeapon: "staff", weaponColor: 0xffd244, weaponGlow: 0xffaa11, leftWeapon: "orb", leftWeaponColor: 0x66ff66, leftWeaponGlow: 0x33cc33,
    width: 1.08, heightMul: 1.12
  });

  // 253-256: ALL FOUR MYCONIDS (Distinct mushroom cap architectures, bioluminescent spots & proportions!)
  M["Myconid Sprout"] = (K) => {
    const rig = K.createRig("Myconid Sprout");
    const stem = K.mat(0xc8b8c4, { rough: 0.82 });
    const cap = K.mat(0x7c4892, { rough: 0.72 });
    const spot = K.mat(0x88ffee, { emissive: 0x44ddcc, emissiveIntensity: 0.85 });
    K.add(rig.body, K.G.cyl(0.22, 0.28, 0.68, 9), stem, [0, 0.56, 0]);
    const head = K.grp('head'); head.position.set(0, 0.92, 0);
    K.add(head, K.G.sphere(0.45, 11, 8), cap, [0, 0.12, 0], null, [1.15, 0.68, 1.15]);
    for (let i = 0; i < 4; i++) {
      const ang = (i / 4) * Math.PI * 2;
      K.add(head, K.G.sphere(0.06, 6, 5), spot, [Math.cos(ang) * 0.34, 0.24, Math.sin(ang) * 0.34]);
    }
    rig.body.add(head); rig.head = head;
    const aL = K.makeLimb(0.38, 0.06, 0.05, stem, { end: 'hand', name: 'leftArm' });
    const aR = K.makeLimb(0.38, 0.06, 0.05, stem, { end: 'hand', name: 'rightArm' });
    aL.position.set(-0.26, 0.72, 0); aR.position.set(0.26, 0.72, 0);
    const lL = K.makeLimb(0.32, 0.08, 0.08, stem, { end: 'boot', name: 'leftLeg' });
    const lR = K.makeLimb(0.32, 0.08, 0.08, stem, { end: 'boot', name: 'rightLeg' });
    lL.position.set(-0.14, 0.30, 0); lR.position.set(0.14, 0.30, 0);
    rig.body.add(aL, aR, lL, lR); rig.leftArm = aL; rig.rightArm = aR; rig.leftLeg = lL; rig.rightLeg = lR;
    return K.finalize(rig, "Small");
  };

  M["Myconid Adult"] = (K) => K.buildHumanoid({
    name: "Myconid Adult", size: "Medium", skinColor: 0xb8a8ba, armorColor: 0x9c88a4, clothColor: 0x624472,
    accentColor: 0x66e8cc, eyeColor: 0x66ffee, bareArms: true, width: 1.05, heightMul: 0.98,
    extraFn: (rig) => {
      const capM = K.mat(0x6e3c82, { rough: 0.7 });
      K.add(rig.head, K.G.cone(0.62, 0.42, 12), capM, [0, 0.40, 0]);
    }
  });

  M["Myconid Spore Servant"] = (K) => K.buildHumanoid({
    name: "Myconid Spore Servant", size: "Medium", skinColor: 0x7c7e74, armorColor: 0x5c5e54,
    clothColor: 0x42443c, accentColor: 0xa8e858, eyeColor: 0xaaff44, hunch: 0.30, bareArms: true,
    leftArmPose: [-1.05], rightArmPose: [-1.15], width: 1.04, heightMul: 1.0,
    extraFn: (rig, torso) => {
      const shroom = K.mat(0x88b848, { emissive: 0x447718, emissiveIntensity: 0.45 });
      K.add(rig.head, K.G.sphere(0.30, 9, 6), shroom, [0.15, 0.34, 0], null, [1.2, 0.48, 1.2]);
      K.add(torso, K.G.sphere(0.24, 8, 6), shroom, [-0.34, 0.74, 0.08], null, [1.2, 0.45, 1.2]);
    }
  });

  M["Myconid Sovereign"] = (K) => K.buildHumanoid({
    name: "Myconid Sovereign", size: "Large", skinColor: 0xa48cb8, armorColor: 0x6c4c84, clothColor: 0x482c64,
    accentColor: 0x55ffee, eyeColor: 0x77ffee, bareArms: true, pauldrons: true, width: 1.24, heightMul: 1.18,
    extraFn: (rig, torso, ctx) => {
      const cap1 = K.mat(0x522676, { rough: 0.65 });
      const glow = K.mat(0x55ffee, { emissive: 0x22ddcc, emissiveIntensity: 0.9 });
      K.add(rig.head, K.G.sphere(0.88, 14, 9), cap1, [0, 0.48, 0], null, [1.25, 0.52, 1.25]);
      K.add(rig.head, K.G.torus(0.92, 0.04, 6, 20), glow, [0, 0.36, 0], [Math.PI / 2, 0, 0]);
      K.add(torso, K.G.sphere(0.38, 9, 6), cap1, [-0.52, 0.82, 0], null, [1.2, 0.45, 1.2]);
      K.add(torso, K.G.sphere(0.38, 9, 6), cap1, [0.52, 0.82, 0], null, [1.2, 0.45, 1.2]);
    }
  });

  // 257: Nalfeshnee — massive bloated boar-faced abyssal demon with comical small feathered wings, tusks & glowing halo-nimbus
  M["Nalfeshnee"] = (K) => K.buildHumanoid({
    name: "Nalfeshnee", size: "Large", headType: "beast", hornStyle: "ears", snoutLen: 0.58,
    skinColor: 0x7c4a46, armorColor: 0x623836, clothColor: 0x3e2224, accentColor: 0xe6d4b0, eyeColor: 0xffcc22,
    bellyBulge: true, bareArms: true, armEnd: "claw", footEnd: "claw",
    wings: "feathered", wingSpan: 1.45, wingColor: 0x5c3638, width: 1.62, heightMul: 1.16,
    extraFn: (rig, torso, ctx) => {
      K.add(rig.jaw, K.G.cone(0.08, 0.32, 5), ctx.accent, [-0.22, 0.08, 0.32], [0.4, 0, 0.2]);
      K.add(rig.jaw, K.G.cone(0.08, 0.32, 5), ctx.accent, [0.22, 0.08, 0.32], [0.4, 0, -0.2]);
    }
  });

  // 258: Night Hag — dark blue-violet horned fiend-witch in tattered shadow cloak with soul-bag & glowing nightmare eyes
  M["Night Hag"] = (K) => K.buildHumanoid({
    name: "Night Hag", size: "Medium", skinColor: 0x3a325c, armorColor: 0x241c3c, clothColor: 0x1c142e,
    accentColor: 0xcc55ff, eyeColor: 0xff44ee, horns: true, hornScale: 0.72, hairColor: 0x181224,
    lowerBody: "robe", cape: true, hunch: 0.24, armEnd: "claw", leftWeapon: "orb", leftWeaponColor: 0xcc44ff, leftWeaponGlow: 0xaa11ee,
    width: 0.96, heightMul: 1.02
  });

  // 259: Nightmare — ICONIC pitch-black fiendish warhorse with blazing orange-red flame mane, flaming tail & fiery hooves!
  M["Nightmare"] = (K) => K.buildQuadruped({
    name: "Nightmare", size: "Large", skinColor: 0x18141a, accentColor: 0xff5510, eyeColor: 0xffaa18,
    emissive: 0x330800, width: 0.96, length: 1.88, legLen: 1.08, footEnd: "hoof",
    hornStyle: "mane", hornColor: 0xff5510, snoutLen: 0.95, tailSegs: 5, tailTip: "flame",
    extraFn: (rig) => {
      const fl = K.mat(0xff5510, { emissive: 0xff3300, emissiveIntensity: 1.2 });
      [rig.leftArm, rig.rightArm, rig.leftLeg, rig.rightLeg].forEach(lg => {
        if (lg) K.add(lg, K.G.cone(0.16, 0.36, 6), fl, [0, -0.95, 0]);
      });
    }
  });

  // 260: Noble — refined aristocrat in plumed velvet doublet, flowing cape & ornate rapier
  M["Noble"] = (K) => K.buildHumanoid({
    name: "Noble", size: "Medium", helm: "tricorn", helmColor: 0x3c1e4c, plumeColor: 0xf4e4c4,
    skinColor: 0xd4ad8e, armorColor: 0x4c2462, armorMetal: 0.1, clothColor: 0x622c7a, accentColor: 0xecc24a,
    eyeColor: 0x2c2420, cape: true, rightWeapon: "rapier", weaponColor: 0xd8e0ea, width: 0.92, heightMul: 1.02
  });

  // 261: Noble Prodigy — radiant gilded arcane duelist in crowned high-collared mantle with enchanted rapier & charm orb
  M["Noble Prodigy"] = (K) => K.buildHumanoid({
    name: "Noble Prodigy", size: "Medium", helm: "crown", helmColor: 0xf2ca48, skinColor: 0xd2a888,
    armorColor: 0x1e3c6e, armorMetal: 0.45, clothColor: 0x8a1e3c, accentColor: 0xf6cf50, eyeColor: 0x66e0ff,
    cape: true, collar: true, pauldrons: true, rightWeapon: "rapier", weaponColor: 0xaaeeff, weaponGlow: 0x44bbff,
    leftWeapon: "orb", leftWeaponColor: 0xff88dd, leftWeaponGlow: 0xee44bb, width: 0.96, heightMul: 1.06
  });

  // 262: Nothic — creepy hunched gaunt subterranean aberration with ONE HUGE glowing emerald eye in its skull!
  M["Nothic"] = (K) => K.buildHumanoid({
    name: "Nothic", size: "Medium", cyclops: true, skinColor: 0x5c6858, armorColor: 0x4c5448,
    clothColor: 0x383e36, accentColor: 0x66ff44, eyeColor: 0x55ff33, hunch: 0.42, bareArms: true,
    armLenMul: 1.24, armEnd: "claw", footEnd: "claw", digitigrade: true, headScale: 1.25, width: 0.88, heightMul: 0.94
  });

  // 263: Nycaloth — towering green-scaled gargoyle-like yugoloth fiend with huge bat wings, dog-snout & massive battleaxe
  M["Nycaloth"] = (K) => K.buildHumanoid({
    name: "Nycaloth", size: "Large", headType: "beast", hornStyle: "swept", hornLen: 0.85, snoutLen: 0.65,
    skinColor: 0x3c5c3e, armorColor: 0x2c3c2e, clothColor: 0x222c24, accentColor: 0xc29c40, eyeColor: 0xffcc22,
    bareArms: true, armEnd: "claw", footEnd: "claw", digitigrade: true,
    wings: "bat", wingSpan: 2.65, wingColor: 0x2a442e, rightWeapon: "greataxe", weaponColor: 0x9aa6b4,
    width: 1.30, heightMul: 1.18
  });

  // 264: Ochre Jelly — undulating translucent golden-amber acidic slime mound with shimmering bubbles & curved pseudopods
  M["Ochre Jelly"] = (K) => {
    const rig = K.createRig("Ochre Jelly");
    const jelly = K.mat(0xd88e22, { rough: 0.16, transparent: true, opacity: 0.76, emissive: 0x663804, emissiveIntensity: 0.32, tex: 'none' });
    const core = K.mat(0xf4c248, { transparent: true, opacity: 0.84, rough: 0.10, tex: 'none' });
    const mound = K.lathe([[1.04, 0], [0.96, 0.18], [0.80, 0.44], [0.56, 0.74], [0.01, 0.86]], 11, { pleats: 6, pleatAmp: 0.14 });
    K.add(rig.body, mound, jelly);
    K.add(rig.body, K.sculptedSphere(0.50, 9, 7, 'organic', 0.14), core, [-0.14, 0.46, 0.14], null, [1.0, 0.72, 0.95]);
    for (const sx of [-1, 1]) {
      const p = K.makeCurvedTentacle([[0, 0, 0], [sx * 0.34, 0.36, 0.24], [sx * 0.46, 0.76, 0.58]], 0.18, 0.055, jelly, { name: 'ojPod_' + sx });
      p.position.set(sx * 0.52, 0.42, 0.32); rig.body.add(p); rig.tentacles.push(p);
    }
    return K.finalize(rig, "Large");
  };

  // 265: Ogre — bulky dull-ochre tusked brute with protruding belly, hide loincloth & massive studded greatclub
  M["Ogre"] = (K) => K.buildHumanoid({
    name: "Ogre", size: "Large", skinColor: 0x9c8a66, armorColor: 0x5c422c, clothColor: 0x483220,
    accentColor: 0x8e7c58, eyeColor: 0x382418, tusks: true, bellyBulge: true, bareArms: true,
    rightWeapon: "greatclub", weaponColor: 0x6a4824, width: 1.46, heightMul: 1.08
  });

  // 266: Ogrillon Ogre — armored battle-scarred half-orc ogre with iron pauldron, tusks & heavy battleaxe
  M["Ogrillon Ogre"] = (K) => K.buildHumanoid({
    name: "Ogrillon Ogre", size: "Large", skinColor: 0x6c7c52, armorColor: 0x484440, armorMetal: 0.55,
    clothColor: 0x62241c, accentColor: 0x9c8c74, eyeColor: 0xffaa22, tusks: true, pauldrons: true,
    spikedPauldrons: true, bareArms: true, rightWeapon: "battleaxe", leftWeapon: "spear", width: 1.34, heightMul: 1.06
  });

  // 267: Oni — towering cerulean-skinned Japanese-folklore ogre-mage with ivory horns, wild white mane & oversized glaive!
  M["Oni"] = (K) => K.buildHumanoid({
    name: "Oni", size: "Large", skinColor: 0x3a648c, armorColor: 0x6c1c24, armorMetal: 0.45,
    clothColor: 0x261624, accentColor: 0xebc248, eyeColor: 0xffee33, horns: true, hornScale: 1.1, hornColor: 0xf0e8d4,
    tusks: true, hairColor: 0xeef2f8, pauldrons: true, cape: true,
    rightWeapon: "glaive", weaponColor: 0x88ddff, weaponGlow: 0x33aaff, weaponScale: 1.2, width: 1.28, heightMul: 1.16
  });

  // 268: Otyugh — ICONIC tripod-legged garbage-pit aberration with huge gaping central maw, 2 spiked tentacles & tall eye-stalk!
  M["Otyugh"] = (K) => {
    const rig = K.createRig("Otyugh");
    const hide = K.mat(0x6e5c48, { rough: 0.88 });
    const wart = K.mat(0x524436, { rough: 0.92 });
    const gum = K.mat(0x7c242e, { rough: 0.45 });
    const toothM = K.mat(0xe6dcc4, { rough: 0.4 });
    const eyeM = K.mat(0xffcc22, { emissive: 0xdd8800, emissiveIntensity: 0.85 });
    // Bulbous bloated oval body
    K.add(rig.body, K.G.sphere(0.95, 12, 9), hide, [0, 0.95, 0], null, [1.22, 0.88, 1.12]);
    // 3 heavy tripod legs!
    for (let i = 0; i < 3; i++) {
      const ang = (i / 3) * Math.PI * 2 + Math.PI / 6;
      const lg = K.makeLimb(0.82, 0.24, 0.16, wart, { end: 'claw', name: 'otLeg_' + i });
      lg.position.set(Math.cos(ang) * 0.72, 0.68, Math.sin(ang) * 0.72);
      rig.body.add(lg); rig.extraLegs.push(lg);
    }
    // Giant gaping front maw with shared properly oriented fangs
    const jaw = K.grp('jaw'); jaw.position.set(0, 0.72, 0.78);
    K.add(rig.body, K.G.box(0.96, 0.36, 0.32), gum, [0, 0.88, 0.88]);
    K.add(jaw, K.G.box(0.90, 0.18, 0.38), hide, [0, -0.08, 0.16]);
    K.addToothRow(rig.body, { upper: true, mode: 'arch', count: 7, width: 0.78, zFront: 1.02, zCurve: 0.08, gumY: 1.04, len: 0.20, radius: 0.052, toothMat: toothM });
    K.addToothRow(jaw, { upper: false, mode: 'arch', count: 6, interlock: true, width: 0.72, zFront: 0.28, zCurve: 0.06, gumY: 0.02, len: 0.18, radius: 0.048, toothMat: toothM });
    rig.body.add(jaw); rig.jaw = jaw;
    // Tall central eyestalk with glowing eye (not double-bound to rig.head!)
    const es = K.makeCurvedTentacle([[0, 0, 0], [0, 0.46, 0.10], [0, 0.92, 0.24]], 0.12, 0.055, hide, { tip: 'eye', tipMat: eyeM, name: 'otEyeStalk' });
    es.position.set(0, 1.55, 0.25); rig.body.add(es); rig.eyestalks.push(es);
    // 2 long curved spiked grasping tentacles!
    for (const sx of [-1, 1]) {
      const tn = K.makeCurvedTentacle([[0, 0, 0], [sx * 0.56, 0.24, 0.42], [sx * 1.12, -0.06, 0.98], [sx * 1.44, 0.26, 1.48]], 0.13, 0.048, hide, { tip: 'spikes', tipMat: toothM, name: 'otTent_' + sx });
      tn.position.set(sx * 0.85, 1.05, 0.38); rig.body.add(tn); rig.tentacles.push(tn);
    }
    return K.finalize(rig, "Large");
  };

  // 269: Owlbear — REBUILT hulking hunched feathered predator-brute: proportioned dark horn hooked beak, curved raptor brow, swept ear tufts, layered chest/arm feathers & heavy bear talons!
  M["Owlbear"] = (K) => {
    const rig = K.createRig("Owlbear");
    const fur = K.mat(0x523722, { rough: 0.88, tex: 'fur', bumpScale: 0.024 });
    const featherDark = K.mat(0x5c3e24, { rough: 0.84, tex: 'feathers', bumpScale: 0.022 });
    const featherMid = K.mat(0x735234, { rough: 0.84, tex: 'feathers', bumpScale: 0.020 });
    const featherBreast = K.mat(0x886442, { rough: 0.82, tex: 'feathers', bumpScale: 0.018 });
    const beakM = K.mat(0x3a3228, { rough: 0.28, metal: 0.14, tex: 'bone' });
    const talonM = K.mat(0x1e1814, { rough: 0.30, tex: 'bone' });
    const eyeM = K.mat(0xffaa14, { emissive: 0xff7700, emissiveIntensity: 1.05, rough: 0.10, tex: 'none' });

    const lL = K.makeLimb(0.92, 0.24, 0.16, fur, { smoothLeg: true, end: 'paw', clawMat: talonM, haunch: true, bendZ: -0.10, name: 'leftLeg' });
    const lR = K.makeLimb(0.92, 0.24, 0.16, fur, { smoothLeg: true, end: 'paw', clawMat: talonM, haunch: true, bendZ: -0.10, name: 'rightLeg' });
    lL.position.set(-0.38, 0.92, -0.06); lR.position.set(0.38, 0.92, -0.06);
    rig.body.add(lL, lR); rig.leftLeg = lL; rig.rightLeg = lR;

    const torso = K.grp('torso');
    torso.position.set(0, 0.90, 0);
    torso.rotation.x = 0.26;
    rig.body.add(torso);

    const chestGeo = K.paintVerts(K.lathe([
      [0.01, 0.0], [0.36, 0.08], [0.42, 0.32], [0.54, 0.62], [0.68, 0.92], [0.62, 1.12], [0.32, 1.24], [0.01, 1.28]
    ], 11, { squashZ: 0.86 }), { top: 0xffffff, bot: 0x8c7c6e, inPlace: true });
    K.add(torso, chestGeo, fur, [0, 0, 0]);
    K.add(torso, K.G.sphere(0.56, 10, 7), featherDark, [0, 0.94, -0.10], null, [1.26, 0.78, 0.95]);
    // Overlapping rounded owl-plumage chest scallops shingled smoothly downward along the chest contour (NEVER reads as teeth!)
    for (let row = 0; row < 3; row++) {
      const count = 6 - row;
      const matRow = row === 0 ? featherDark : (row === 1 ? featherMid : featherBreast);
      for (let i = 0; i < count; i++) {
        const ang = ((i / (count - 1)) - 0.5) * (1.75 - row * 0.22);
        K.add(torso, K.G.featherPlume(), matRow,
          [Math.sin(ang) * (0.48 - row * 0.05), 1.04 - row * 0.22, Math.cos(ang) * (0.46 - row * 0.04) + 0.02],
          [-0.16, ang, Math.PI], [0.68, 0.42, 0.55]);
      }
    }

    const aL = K.makeLimb(1.12, 0.23, 0.14, fur, { lowerMat: featherDark, end: 'claw', clawMat: talonM, haunch: true, restRot: [0.05, 0, 0.22], name: 'leftArm' });
    const aR = K.makeLimb(1.12, 0.23, 0.14, fur, { lowerMat: featherDark, end: 'claw', clawMat: talonM, haunch: true, restRot: [0.05, 0, -0.22], name: 'rightArm' });
    aL.position.set(-0.68, 1.04, 0.06); aR.position.set(0.68, 1.04, 0.06);
    for (let f = 0; f < 3; f++) {
      K.add(aL.userData.poseGroup, K.G.featherBlade(), featherBreast, [-0.14, -0.42 - f * 0.20, -0.06], [-0.4, -0.3, -2.2], [0.42, 0.42, 0.35]);
      K.add(aR.userData.poseGroup, K.G.featherBlade(), featherBreast, [0.14, -0.42 - f * 0.20, -0.06], [-0.4, 0.3, 2.2], [0.42, 0.42, 0.35]);
    }
    torso.add(aL, aR); rig.leftArm = aL; rig.rightArm = aR;

    // Fierce horned-owl head with PROPORTIONED dark horn hooked beak & swept-back ear tufts!
    const { head, jaw } = K.makeBeakedHead({
      scale: 1.04, skinMat: featherDark, beakMat: beakM, eyeMat: eyeM,
      earTufts: true, crestMat: featherBreast, beakLen: 0.96
    });
    head.position.set(0, 1.24, 0.22);
    torso.add(head); rig.head = head; rig.jaw = jaw;
    return K.finalize(rig, "Large");
  };

  // 270: Primeval Owlbear — colossal ancient snowy-and-umber apex horned-owl grizzly with mossy ridge back, dark hooked beak & feathered wing-arms!
  M["Primeval Owlbear"] = (K) => {
    const rig = K.createRig("Primeval Owlbear");
    const fur = K.mat(0x3a322c, { rough: 0.90, tex: 'fur', bumpScale: 0.025 });
    const snowy = K.mat(0xd4cec0, { rough: 0.82, tex: 'feathers', bumpScale: 0.022 });
    const moss = K.mat(0x3e622e, { rough: 0.92, tex: 'stone' });
    const beakM = K.mat(0x302a24, { rough: 0.26, metal: 0.16, tex: 'bone' });
    const talonM = K.mat(0x181412, { rough: 0.28, tex: 'bone' });
    const eyeM = K.mat(0xffdd22, { emissive: 0xffaa00, emissiveIntensity: 1.15, rough: 0.10, tex: 'none' });

    const lL = K.makeLimb(1.04, 0.28, 0.18, fur, { smoothLeg: true, end: 'paw', clawMat: talonM, haunch: true, bendZ: -0.10, name: 'leftLeg' });
    const lR = K.makeLimb(1.04, 0.28, 0.18, fur, { smoothLeg: true, end: 'paw', clawMat: talonM, haunch: true, bendZ: -0.10, name: 'rightLeg' });
    lL.position.set(-0.46, 1.04, -0.08); lR.position.set(0.46, 1.04, -0.08);
    rig.body.add(lL, lR); rig.leftLeg = lL; rig.rightLeg = lR;

    const torso = K.grp('torso');
    torso.position.set(0, 1.02, 0); torso.rotation.x = 0.28;
    rig.body.add(torso);
    const chestGeo = K.paintVerts(K.lathe([
      [0.01, 0.0], [0.42, 0.10], [0.50, 0.38], [0.64, 0.72], [0.80, 1.06], [0.72, 1.28], [0.38, 1.42], [0.01, 1.46]
    ], 11, { squashZ: 0.88 }), { top: 0xffffff, bot: 0x827c78, inPlace: true });
    K.add(torso, chestGeo, fur);
    K.add(torso, K.G.foliageClump(0.55), moss, [0, 1.12, -0.32], null, [1.45, 0.75, 0.95]);
    for (let i = 0; i < 6; i++) {
      const ang = ((i / 5) - 0.5) * 1.75;
      K.add(torso, K.G.featherPlume(), snowy, [Math.sin(ang) * 0.54, 1.14, Math.cos(ang) * 0.52 + 0.04], [-0.18, ang, Math.PI], [0.78, 0.48, 0.62]);
    }

    const aL = K.makeLimb(1.28, 0.27, 0.16, fur, { lowerMat: snowy, end: 'claw', clawMat: talonM, haunch: true, restRot: [0.05, 0, 0.24], name: 'leftArm' });
    const aR = K.makeLimb(1.28, 0.27, 0.16, fur, { lowerMat: snowy, end: 'claw', clawMat: talonM, haunch: true, restRot: [0.05, 0, -0.24], name: 'rightArm' });
    aL.position.set(-0.78, 1.18, 0.08); aR.position.set(0.78, 1.18, 0.08);
    torso.add(aL, aR); rig.leftArm = aL; rig.rightArm = aR;

    const wL = K.makeWing('feathered', 1.65, 0.92, fur, snowy, -1, [0.14, 0.28, 0]);
    const wR = K.makeWing('feathered', 1.65, 0.92, fur, snowy, 1, [0.14, -0.28, 0]);
    wL.position.set(-0.42, 1.12, -0.26); wR.position.set(0.42, 1.12, -0.26);
    torso.add(wL, wR); rig.leftWing = wL; rig.rightWing = wR;

    const { head, jaw } = K.makeBeakedHead({
      scale: 1.16, skinMat: snowy, beakMat: beakM, eyeMat: eyeM,
      earTufts: true, crest: true, crestMat: fur, beakLen: 1.02
    });
    head.position.set(0, 1.40, 0.26);
    torso.add(head); rig.head = head; rig.jaw = jaw;
    return K.finalize(rig, "Huge");
  };

})(window);
