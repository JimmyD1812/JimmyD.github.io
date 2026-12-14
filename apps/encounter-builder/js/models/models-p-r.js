/* ============================================================================
   Procedural 3D Monster Models: P – R (36 Monsters, #271–#306)
   Every monster has its own individually specified silhouette & anatomy.
   ============================================================================ */
(function (global) {
  'use strict';
  const M = global.MONSTER_MODELS = global.MONSTER_MODELS || {};

  // 271: Pegasus — pure snow-white celestial winged stallion with sweeping radiant feathered wings & golden hooves
  M["Pegasus"] = (K) => K.buildQuadruped({
    name: "Pegasus", size: "Large", skinColor: 0xf4f4fa, accentColor: 0xeec858, eyeColor: 0x66ccff,
    width: 0.92, length: 1.85, legLen: 1.08, footEnd: "hoof", hornStyle: "mane", hornColor: 0xf8f4e8,
    snoutLen: 0.92, wings: "feathered", wingSpan: 2.85, wingColor: 0xffffff, tailSegs: 5, tailTip: "none"
  });

  // 272: Performer — charismatic travelling minstrel in feathered beret holding a lute & shortsword
  M["Performer"] = (K) => K.buildHumanoid({
    name: "Performer", size: "Medium", helm: "bandana", helmColor: 0x8a2844, skinColor: 0xd0a686,
    armorColor: 0x366478, clothColor: 0x8a2844, accentColor: 0xe6bc48, eyeColor: 0x2c241e,
    cape: true, rightWeapon: "lute", leftWeapon: "sword", width: 0.90, heightMul: 1.0
  });

  // 273: Performer Maestro — flamboyant virtuoso bard in plumed tricorn & crimson velvet coat with rapier & lute
  M["Performer Maestro"] = (K) => K.buildHumanoid({
    name: "Performer Maestro", size: "Medium", helm: "tricorn", helmColor: 0x621632, plumeColor: 0xf6cf52,
    skinColor: 0xcca284, armorColor: 0x5c1830, clothColor: 0x243458, accentColor: 0xf2c648, eyeColor: 0x66ddff,
    cape: true, collar: true, rightWeapon: "rapier", weaponColor: 0xff88dd, weaponGlow: 0xdd33aa,
    leftWeapon: "lute", leftWeaponColor: 0xc28a38, width: 0.96, heightMul: 1.04
  });

  // 274: Performer Legend — dazzling mythic bardic superstar wreathed in radiant golden music-aura rings
  M["Performer Legend"] = (K) => K.buildHumanoid({
    name: "Performer Legend", size: "Medium", helm: "crown", helmColor: 0xf8d458, skinColor: 0xd0a888,
    armorColor: 0x7a1a42, clothColor: 0x2a184a, accentColor: 0xffdf60, eyeColor: 0xffee88,
    cape: true, collar: true, pauldrons: true, halo: true,
    rightWeapon: "rapier", weaponColor: 0xffee77, weaponGlow: 0xffbb22, leftWeapon: "lute", leftWeaponColor: 0xf2c244,
    width: 1.0, heightMul: 1.08,
    extraFn: (rig, torso) => {
      K.add(torso, K.G.torus(0.76, 0.025, 6, 20), K.mat(0xffe066, { emissive: 0xffaa18, emissiveIntensity: 1.0 }), [0, 0.65, 0], [0.4, 0.3, 0]);
    }
  });

  // 275: Peryton — eerie winged predator combining an antlered stag head & giant dark eagle body!
  M["Peryton"] = (K) => K.buildQuadruped({
    name: "Peryton", size: "Medium", skinColor: 0x3a4838, accentColor: 0x283228, eyeColor: 0xff4422,
    width: 0.88, length: 1.25, legLen: 0.88, legPairs: 1, footEnd: "claw",
    hornStyle: "antlers", hornLen: 1.1, hornColor: 0xc8bca0, snoutLen: 0.82,
    wings: "feathered", wingSpan: 2.35, wingColor: 0x2c3c2e, tailSegs: 4, tailTip: "fin"
  });

  // 276: Phase Spider — giant shimmering blue-white ethereal eight-legged arachnid with sculpted carapace, curved jointed legs & venomous fangs!
  M["Phase Spider"] = (K) => {
    const rig = K.createRig("Phase Spider");
    const chit = K.mat(0x32609c, { rough: 0.24, metal: 0.32, emissive: 0x163866, emissiveIntensity: 0.4 });
    const pale = K.mat(0xd4ecff, { rough: 0.18, emissive: 0x55aaff, emissiveIntensity: 0.6 });
    const eyeM = K.mat(0x66ffff, { emissive: 0x33eeff, emissiveIntensity: 1.15 });
    K.add(rig.body, K.G.domedShell(0.78), chit, [0, 0.94, -0.78], null, [1.05, 0.90, 1.35]);
    K.add(rig.body, K.G.featherBlade(), pale, [0, 1.54, -0.78], [Math.PI / 2, 0, 0], [0.85, 1.15, 0.45]);
    const head = K.grp('head'); head.position.set(0, 0.84, 0.36);
    K.add(head, K.G.domedShell(0.46), chit, [0, 0, 0]);
    for (let i = 0; i < 6; i++) {
      K.addDetailedEye(head, 0.062, eyeM, [(i - 2.5) * 0.11, 0.12 + (i % 2) * 0.08, 0.44], { noPupil: true });
    }
    const jaw = K.grp('jaw'); jaw.position.set(0, -0.14, 0.38);
    K.addCurvedHorn(jaw, 'forward', 0.36, 0.055, pale, [-0.14, -0.02, 0.02], -1);
    K.addCurvedHorn(jaw, 'forward', 0.36, 0.055, pale, [0.14, -0.02, 0.02], 1);
    head.add(jaw); rig.body.add(head); rig.head = head; rig.jaw = jaw;
    for (let i = 0; i < 4; i++) {
      for (const sx of [-1, 1]) {
        const sp = K.grp(`psLeg_${i}_${sx}`);
        sp.position.set(sx * 0.40, 0.84, 0.25 - i * 0.36);
        const lg = K.taperTube([[0, 0, 0], [sx * 0.62, 0.48, 0.06], [sx * 1.05, -0.78, 0.02]], 0.082, 0.022, 8, 12);
        K.add(sp, lg, i % 2 === 0 ? chit : pale);
        rig.body.add(sp); rig.extraLegs.push(sp);
      }
    }
    return K.finalize(rig, "Large");
  };

  // 277: Piercer — rocky conical cavern stalactite-snail with peering slit eye & barbed dropping spike!
  M["Piercer"] = (K) => {
    const rig = K.createRig("Piercer");
    const stone = K.mat(0x6e6a64, { rough: 0.94 });
    const slug = K.mat(0x8a7c70, { rough: 0.65 });
    const eyeM = K.mat(0xffaa22, { emissive: 0xdd7700, emissiveIntensity: 0.9 });
    K.add(rig.body, K.G.cone(0.56, 1.85, 8), stone, [0, 1.15, 0]);
    K.add(rig.body, K.G.sphere(0.45, 9, 7), slug, [0, 0.24, 0.12], null, [1.1, 0.45, 1.25]);
    const head = K.grp('head'); head.position.set(0, 0.42, 0.48);
    K.add(head, K.G.sphere(0.09, 7, 6), eyeM, [0, 0, 0]);
    rig.body.add(head); rig.head = head;
    return K.finalize(rig, "Medium");
  };

  // 278: Pirate — salty buccaneer in red headscarf with cutlass scimitar & belt sash
  M["Pirate"] = (K) => K.buildHumanoid({
    name: "Pirate", size: "Medium", helm: "bandana", helmColor: 0x9c2020, skinColor: 0xc49672,
    armorColor: 0xdfd8c8, armorMetal: 0, clothColor: 0x2c3c58, accentColor: 0xd8a83c, eyeColor: 0x261c16,
    beardColor: 0x38281c, rightWeapon: "scimitar", leftWeapon: "dagger", width: 0.98, heightMul: 1.0
  });

  // 279: Pirate Captain — dashing corsair captain in plumed tricorn hat & long naval coat wielding rapier & flintlock pistol
  M["Pirate Captain"] = (K) => K.buildHumanoid({
    name: "Pirate Captain", size: "Medium", helm: "tricorn", helmColor: 0x222634, plumeColor: 0xd83228,
    skinColor: 0xc2926e, armorColor: 0x6e1c24, clothColor: 0x1c2438, accentColor: 0xebc044, eyeColor: 0x221a14,
    beardColor: 0x2c2018, cape: true, pauldrons: true, rightWeapon: "rapier", leftWeapon: "pistol", width: 1.06, heightMul: 1.04
  });

  // 280: Pirate Admiral — imposing gold-braided dread-fleet commander with feathered grand tricorn, twin pistols & broad cutlass
  M["Pirate Admiral"] = (K) => K.buildHumanoid({
    name: "Pirate Admiral", size: "Medium", helm: "tricorn", helmColor: 0x161c2c, plumeColor: 0xf4cc48,
    skinColor: 0xb88a68, armorColor: 0x1a2844, armorMetal: 0.4, clothColor: 0x7c141c, accentColor: 0xf6ce48,
    eyeColor: 0xffaa22, beardColor: 0x423834, cape: true, collar: true, pauldrons: true,
    rightWeapon: "scimitar", weaponColor: 0xdce4ee, leftWeapon: "pistol", leftWeaponColor: 0xd8a840, width: 1.14, heightMul: 1.10
  });

  // 281: Pit Fiend — supreme crimson-armored devil general of Hell with gigantic bat wings, horned skull crest, flaming mace & whip!
  M["Pit Fiend"] = (K) => K.buildHumanoid({
    name: "Pit Fiend", size: "Large", skinColor: 0x981612, skinEmissive: 0x480804,
    armorColor: 0x341618, armorMetal: 0.78, clothColor: 0x200c0e, accentColor: 0xf0aa28, eyeColor: 0xffee33,
    horns: true, hornScale: 1.8, hornColor: 0x1a0e0e, tusks: true, pauldrons: true, spikedPauldrons: true,
    bareArms: true, armEnd: "claw", footEnd: "hoof", digitigrade: true,
    wings: "bat", wingSpan: 2.95, wingColor: 0x621010, wingBoneColor: 0x8e1814,
    rightWeapon: "morningstar", weaponColor: 0xff6618, weaponGlow: 0xff3300, weaponScale: 1.2,
    leftWeapon: "whip", leftWeaponColor: 0xff8822, leftWeaponGlow: 0xff4400,
    tail: true, tailSpines: true, tailTip: "spikes", width: 1.42, heightMul: 1.24
  });

  // 282: Pixie — jewel-like glowing emerald-clad woodland sprite with huge iridescent butterfly wings, golden fairy-dust ring & star-wand!
  M["Pixie"] = (K) => K.buildHumanoid({
    name: "Pixie", size: "Tiny", skinColor: 0xf4d6c0, armorColor: 0x3eb84e, clothColor: 0x268838,
    accentColor: 0xffee66, eyeColor: 0x77ffaa, hairColor: 0xf8d24c, ears: "pointed", lowerBody: "robe",
    wings: "insect", wingSpan: 2.55, wingColor: 0x88ffee, wingGlow: 0x44eebb,
    rightWeapon: "wand", weaponColor: 0xffee66, weaponGlow: 0xffcc22, floating: true, flyHeight: 0.42,
    width: 0.86, heightMul: 0.92, headScale: 1.18,
    extraFn: (rig, torso) => {
      const dust = K.mat(0xffee77, { emissive: 0xffcc22, emissiveIntensity: 1.25, tex: 'none' });
      K.add(torso, K.G.torus(0.68, 0.022, 5, 16), dust, [0, 0.52, 0], [Math.PI * 0.44, 0.25, 0]);
      for (let i = 0; i < 4; i++) {
        const a = (i / 4) * Math.PI * 2;
        K.add(torso, K.G.oct(0.055, 0), dust, [Math.cos(a) * 0.72, 0.52 + (i % 2) * 0.24, Math.sin(a) * 0.72]);
      }
    }
  });

  // 283: Pixie Wonderbringer — radiant crowned fey-archmage pixie with shimmering magenta-gold wings & prism orb
  M["Pixie Wonderbringer"] = (K) => K.buildHumanoid({
    name: "Pixie Wonderbringer", size: "Tiny", helm: "crown", helmColor: 0xffe466, skinColor: 0xf2d4c8,
    armorColor: 0x8a38a8, clothColor: 0x622488, accentColor: 0xff88ee, eyeColor: 0xffaaee,
    hairColor: 0xff99dd, ears: "pointed", lowerBody: "robe", cape: true,
    wings: "insect", wingSpan: 2.45, wingColor: 0xff99ee, wingGlow: 0xee44cc,
    rightWeapon: "staff", weaponColor: 0xff88ff, weaponGlow: 0xdd33ff, leftWeapon: "orb", leftWeaponColor: 0xffee66, leftWeaponGlow: 0xffcc22,
    floating: true, flyHeight: 0.78, width: 0.84, heightMul: 0.92
  });

  // 284: Planetar — towering emerald-skinned bald celestial warrior with huge snowy wings & blazing radiant greatsword
  M["Planetar"] = (K) => K.buildHumanoid({
    name: "Planetar", size: "Large", skinColor: 0x56a87c, armorColor: 0xe6e8ec, armorMetal: 0.6,
    clothColor: 0xf4f0e4, accentColor: 0xf4cc48, eyeColor: 0xffffff, halo: true, bareArms: true,
    wings: "feathered", wingSpan: 2.95, wingColor: 0xffffff, wingBoneColor: 0xf0dc98,
    rightWeapon: "greatsword", weaponColor: 0xffee88, weaponGlow: 0xffcc22, weaponScale: 1.22,
    floating: true, flyHeight: 0.52, width: 1.14, heightMul: 1.20
  });

  // 285: Poltergeist — raging invisible-core telekinetic phantom surrounded by orbiting levitating swords & chairs!
  M["Poltergeist"] = (K) => {
    const rig = K.createRig("Poltergeist");
    const wisp = K.mat(0x9ac0e0, { transparent: true, opacity: 0.34, emissive: 0x5588bb, emissiveIntensity: 0.55 });
    const wood = K.mat(0x6e4828, { rough: 0.8 });
    const steel = K.mat(0xb8c2cc, { metal: 0.85, rough: 0.25 });
    rig.floating = true; rig.flyHeight = 0.55;
    K.add(rig.body, K.G.sphere(0.45, 10, 8), wisp, [0, 1.05, 0], null, [0.9, 1.4, 0.9]);
    // Orbiting telekinetically flung debris (blade, table-plank, goblet, stone)
    for (let i = 0; i < 6; i++) {
      const ang = (i / 6) * Math.PI * 2;
      const item = K.grp('debris_' + i);
      item.position.set(Math.cos(ang) * 0.95, 0.85 + (i % 3) * 0.35, Math.sin(ang) * 0.95);
      item.rotation.set(i * 0.7, ang, i * 0.4);
      if (i % 2 === 0) K.add(item, K.G.box(0.55, 0.08, 0.22), wood, [0, 0, 0]);
      else K.add(item, K.G.cone(0.08, 0.55, 4), steel, [0, 0, 0]);
      rig.body.add(item); rig.eyestalks.push(item);
    }
    rig.head = rig.body;
    return K.finalize(rig, "Medium");
  };

  // 286: Priest Acolyte — humble hooded temple initiate in ivory-and-ochre robes holding a plain iron mace
  M["Priest Acolyte"] = (K) => K.buildHumanoid({
    name: "Priest Acolyte", size: "Medium", helm: "hood", helmColor: 0xd8cdb4, skinColor: 0xcca486,
    armorColor: 0xc8bc9e, clothColor: 0x8a6c44, accentColor: 0xd4a840, eyeColor: 0x2c241c,
    lowerBody: "robe", rightWeapon: "mace", width: 0.92, heightMul: 0.98
  });

  // 287: Priest — ordained cleric in gold-trimmed azure vestments with radiant mace & holy scripture tome
  M["Priest"] = (K) => K.buildHumanoid({
    name: "Priest", size: "Medium", skinColor: 0xc8a082, armorColor: 0x2c4e7e, clothColor: 0xf0e8d4,
    accentColor: 0xe8bc42, eyeColor: 0xffe488, hairColor: 0x624a34, lowerBody: "robe", cape: true,
    rightWeapon: "mace", weaponColor: 0xffe066, weaponGlow: 0xffaa18, leftWeapon: "tome", leftWeaponColor: 0x2c4e7e,
    width: 0.98, heightMul: 1.02
  });

  // 288: Archpriest — majestic mitred cathedral high-prelate in gleaming white-and-gold ceremonial robes with sun-halo staff
  M["Archpriest"] = (K) => K.buildHumanoid({
    name: "Archpriest", size: "Medium", helm: "mitre", helmColor: 0xf4eee0, skinColor: 0xc49c80,
    armorColor: 0xf2ece0, armorMetal: 0.35, clothColor: 0x7c1c28, accentColor: 0xf4ca44, eyeColor: 0xfff088,
    beardColor: 0xe0dce0, lowerBody: "robe", cape: true, collar: true, pauldrons: true, halo: true,
    rightWeapon: "staff", weaponColor: 0xffee77, weaponGlow: 0xffbb22, leftWeapon: "orb", leftWeaponColor: 0xfff088, leftWeaponGlow: 0xffcc22,
    width: 1.08, heightMul: 1.10
  });

  // 289: Pseudodragon — tiny cat-sized copper-red familiar dragon with long venomous scorpion-stinger tail!
  M["Pseudodragon"] = (K) => K.buildDragon({
    name: "Pseudodragon", size: "Tiny", age: "wyrmling",
    color: 0xa63c2c, bellyColor: 0xdca06c, accentColor: 0xd88838, hornColor: 0x5c2418, wingColor: 0xb8523c, eyeColor: 0xffee33,
    hornStyle: "swept", hornLen: 0.55, tailMul: 1.45, tailTip: "stinger"
  });

  // 290: Purple Worm — COLOSSAL sculpted ringed subterranean leviathan arching smoothly from the earth with concentric lamprey fang-gullet & stinger!
  M["Purple Worm"] = (K) => {
    const rig = K.createRig("Purple Worm");
    const hide = K.mat(0x5c2872, { rough: 0.44, metal: 0.16 });
    const ringM = K.mat(0x3a144e, { rough: 0.34, metal: 0.26 });
    const gum = K.mat(0x8c1830, { rough: 0.30 });
    const toothM = K.mat(0xf4ead2, { rough: 0.24 });
    const archGeo = K.taperTube([
      [0, 0.45, -1.75], [0, 1.45, -0.85], [0, 2.85, 0.15], [0, 3.05, 1.25], [0, 2.30, 2.02]
    ], 0.62, 0.82, 16, 28, { rings: 14, ringAmp: 0.07 });
    K.add(rig.body, archGeo, hide);
    const head = K.grp('head'); head.position.set(0, 2.28, 2.05);
    K.add(head, K.G.torus(0.76, 0.18, 10, 20), ringM, [0, 0, 0.08]);
    K.add(head, K.G.cyl(0.66, 0.66, 0.18, 16), gum, [0, 0, 0.16], [Math.PI / 2, 0, 0]);
    for (let i = 0; i < 14; i++) {
      const ang = (i / 14) * Math.PI * 2;
      K.add(head, K.G.cone(0.085, 0.42, 6), toothM, [Math.cos(ang) * 0.58, Math.sin(ang) * 0.58, 0.38], [Math.PI / 2, 0, 0]);
    }
    rig.body.add(head); rig.head = head; rig.jaw = head;
    const tail = K.makeChain(5, 0.52, 0.14, 0.56, hide, { dir: [0, 0.25, -1], rings: true, spineMat: ringM, tip: 'stinger', tipMat: toothM, name: 'tail' });
    tail.position.set(0, 0.58, -1.75); rig.body.add(tail); rig.tail = tail;
    return K.finalize(rig, "Gargantuan");
  };

  // 291: Quaggoth — shaggy white-furred feral Underdark bear-ape with long slashing claws & hunched posture
  M["Quaggoth"] = (K) => K.buildHumanoid({
    name: "Quaggoth", size: "Medium", headType: "beast", hornStyle: "mane", hornColor: 0xdcdce0, snoutLen: 0.48,
    skinColor: 0xc8ccd2, armorColor: 0x9ca0a8, clothColor: 0x5c5862, accentColor: 0xe6e8ee, eyeColor: 0xffaa22,
    hunch: 0.32, bareArms: true, armLenMul: 1.22, armEnd: "claw", footEnd: "paw", width: 1.24, heightMul: 1.02
  });

  // 292: Quaggoth Thonot — psionically awakened quaggoth shaman glowing with violet mind-fire & floating crystal shards
  M["Quaggoth Thonot"] = (K) => K.buildHumanoid({
    name: "Quaggoth Thonot", size: "Medium", headType: "beast", hornStyle: "mane", hornColor: 0xc8b4dc, snoutLen: 0.48,
    skinColor: 0xbbb2cc, armorColor: 0x6c4c88, clothColor: 0x42265c, accentColor: 0xd866ff, eyeColor: 0xee66ff,
    hunch: 0.28, bareArms: true, armLenMul: 1.22, armEnd: "claw", footEnd: "paw", width: 1.24, heightMul: 1.04,
    extraFn: (rig, torso) => {
      const psi = K.mat(0xd866ff, { emissive: 0xaa22ee, emissiveIntensity: 1.1 });
      for (let i = 0; i < 4; i++) {
        const ang = (i / 4) * Math.PI * 2;
        K.add(torso, K.G.oct(0.11, 0), psi, [Math.cos(ang) * 0.72, 0.85, Math.sin(ang) * 0.72]);
      }
    }
  });

  // 293: Quasit — tiny hunched emerald-green horned abyssal imp-toad with spiny crest, wicked claws & whip tail (no wings!)
  M["Quasit"] = (K) => K.buildHumanoid({
    name: "Quasit", size: "Tiny", skinColor: 0x467448, armorColor: 0x365c38, clothColor: 0x264428,
    accentColor: 0x88cc44, eyeColor: 0xffee22, horns: true, hornScale: 1.1, ears: "pointed", hunch: 0.34,
    bareArms: true, armEnd: "claw", footEnd: "claw", digitigrade: true, tail: true, tailSpines: true, tailTip: "spikes",
    headScale: 1.32, width: 0.88, heightMul: 0.78
  });

  // 294: Rakshasa — ICONIC aristocratic tiger-headed fiend in opulent crimson-gold velvet smoking robe with curved tiger markings & fierce claws!
  M["Rakshasa"] = (K) => K.buildHumanoid({
    name: "Rakshasa", size: "Medium", headType: "beast", hornStyle: "ears", snoutLen: 0.56,
    skinColor: 0xd87a28, armorColor: 0x7c1824, clothColor: 0x4e101c, accentColor: 0xf0c242, eyeColor: 0x55ff44,
    lowerBody: "robe", cape: true, collar: true, armEnd: "claw", tail: true, width: 1.02, heightMul: 1.08,
    extraFn: (rig) => {
      // Sculpted curved black tiger stripes hugging the feline brow & pale cheek-ruffs (NOT flat boxes!)
      const st = K.mat(0x18120e, { rough: 0.72, tex: 'fur' });
      const ruff = K.mat(0xf2e4cc, { rough: 0.80, tex: 'fur' });
      K.add(rig.head, K.taperTube([[-0.18, 0.24, 0.16], [0, 0.28, 0.20], [0.18, 0.24, 0.16]], 0.024, 0.024, 4, 5), st);
      K.add(rig.head, K.taperTube([[-0.16, 0.30, 0.02], [0, 0.34, 0.05], [0.16, 0.30, 0.02]], 0.024, 0.024, 4, 5), st);
      for (const sx of [-1, 1]) {
        K.add(rig.head, K.G.featherBlade(), ruff, [sx * 0.26, 0.02, 0.08], [0.15, sx * 0.45, -sx * 1.48], [0.28, 0.32, 0.24]);
        K.add(rig.head, K.taperTube([[sx * 0.22, 0.10, 0.18], [sx * 0.26, 0.06, 0.04], [sx * 0.22, 0.04, -0.08]], 0.022, 0.016, 4, 5), st);
      }
    }
  });

  // 295-298: RED DRAGONS (ICONIC twin swept volcanic horns, broad armored ruby chest, chin spikes, crimson inferno wings!)
  M["Red Dragon Wyrmling"] = (K) => K.buildDragon({
    name: "Red Dragon Wyrmling", size: "Medium", age: "wyrmling",
    color: 0xb42218, bellyColor: 0xd88848, accentColor: 0xff6622, hornColor: 0x241816, wingColor: 0x8c1c14, eyeColor: 0xffcc22,
    hornStyle: "swept", hornLen: 0.80, spineCount: 5
  });
  M["Young Red Dragon"] = (K) => K.buildDragon({
    name: "Young Red Dragon", size: "Large", age: "young",
    color: 0xa81c14, bellyColor: 0xd27e3e, accentColor: 0xff5a18, hornColor: 0x1c1210, wingColor: 0x801610, eyeColor: 0xffdd22,
    hornStyle: "swept", hornLen: 1.02, doubleHorns: true, spineCount: 6, widthMul: 1.08
  });
  M["Adult Red Dragon"] = (K) => K.buildDragon({
    name: "Adult Red Dragon", size: "Huge", age: "adult",
    color: 0x9c1610, bellyColor: 0xcc7434, accentColor: 0xff6618, hornColor: 0x160e0c, wingColor: 0x74120e, eyeColor: 0xffee33,
    hornStyle: "swept", hornLen: 1.24, doubleHorns: true, chinSpikes: true, spineCount: 8, widthMul: 1.16, tailTip: "spade"
  });
  M["Ancient Red Dragon"] = (K) => K.buildDragon({
    name: "Ancient Red Dragon", size: "Gargantuan", age: "ancient",
    color: 0x8c100c, bellyColor: 0xc86c2c, accentColor: 0xff7718, hornColor: 0x120a0a, wingColor: 0x680e0a, eyeColor: 0xffff55,
    emissive: 0x330802, emissiveIntensity: 0.3, hornStyle: "swept", hornLen: 1.52, doubleHorns: true, chinSpikes: true,
    spineCount: 10, spineHeight: 1.45, widthMul: 1.26, tailTip: "spikes"
  });

  // 299: Young Remorhaz — REBUILT sleek segmented arctic heat-centipede with articulated carapace, glowing magma dorsal sails, flank legs & mandibles!
  M["Young Remorhaz"] = (K) => {
    const rig = K.createRig("Young Remorhaz");
    const iceBlue = K.mat(0x34749c, { rough: 0.32, metal: 0.28, tex: 'chitin', bumpScale: 0.024 });
    const bellyIce = K.mat(0x7cb0cc, { rough: 0.38, metal: 0.18, tex: 'scalesFine' });
    const furnace = K.mat(0xff5814, { emissive: 0xff3400, emissiveIntensity: 1.22, rough: 0.25, tex: 'none' });
    const eyeM = K.mat(0xffee33, { emissive: 0xffaa00, emissiveIntensity: 1.05, tex: 'none' });

    // Sinuous rearing segmented centipede trunk + articulated tail
    const segPts = [
      [0, 1.24, 0.96], [0, 0.92, 0.68], [0, 0.54, 0.36], [0, 0.36, -0.02], [0, 0.34, -0.44], [0, 0.32, -0.84]
    ];
    K.add(rig.body, K.taperTube(segPts, 0.30, 0.22, 8, 12, { rings: 6, ringAmp: 0.10 }), iceBlue);
    segPts.forEach(([x, y, z], i) => {
      const r = 0.31 - i * 0.015;
      // Armored dorsal carapace plate + glowing orange furnace heat-fin!
      K.add(rig.body, K.G.cyl(r * 0.95, r * 1.08, 0.24, 7), iceBlue, [x, y + 0.04, z], [Math.PI / 2 - (i < 2 ? 0.55 : 0), 0, 0], [1.18, 1.0, 0.78]);
      K.add(rig.body, K.G.featherBlade(), furnace, [x, y + r * 0.85, z - 0.04], [-0.45 - (i < 2 ? 0.35 : 0), Math.PI / 2, 0], [0.36, 0.46, 0.40]);
      if (i >= 1) {
        for (const sx of [-1, 1]) {
          K.add(rig.body, K.taperTube([[0, 0, 0], [sx * 0.28, 0.08, 0.04], [sx * 0.44, -0.34, 0.06]], 0.048, 0.014, 4, 5), bellyIce, [sx * r * 0.85, y - 0.04, z]);
        }
      }
    });
    const tail = K.makeChain(4, 0.20, 0.04, 0.30, iceBlue, { dir: [0, -0.04, -1], spines: true, spineMat: furnace, tip: 'spikes', tipMat: furnace, name: 'tail' });
    tail.position.set(0, 0.32, -0.88);
    rig.body.add(tail); rig.tail = tail;

    // Wide armored insectoid-centipede head with mandibles & glowing furnace crest!
    const { head, jaw } = K.makeJawedHead({ scale: 0.62, skinMat: iceBlue, accentMat: furnace, eyeMat: eyeM, snoutLen: 0.54, hornStyle: 'none' });
    head.position.set(0, 1.32, 1.02);
    for (const sx of [-1, 1]) {
      K.add(jaw, K.taperTube([[sx * 0.14, 0.02, 0.16], [sx * 0.26, 0.00, 0.36], [sx * 0.12, -0.02, 0.52]], 0.048, 0.012, 4, 5), bellyIce);
      K.add(head, K.taperTube([[sx * 0.16, 0.16, 0.08], [sx * 0.34, 0.28, -0.14], [sx * 0.42, 0.22, -0.38]], 0.028, 0.008, 4, 5), furnace);
    }
    rig.body.add(head); rig.head = head; rig.jaw = jaw;
    rig.onUpdate = (t) => { furnace.emissiveIntensity = 1.15 + Math.sin(t * 4.5) * 0.25; };
    return K.finalize(rig, "Large");
  };

  // 300: Remorhaz — REBUILT HUGE towering arctic furnace-centipede: 9 articulated chitin segments, 8 pairs of sharp legs, glowing molten dorsal heat-plates, flared armored chevron hood & serrated mandibles (NO blue ball!)
  M["Remorhaz"] = (K) => {
    const rig = K.createRig("Remorhaz");
    const iceBlue = K.mat(0x26648e, { rough: 0.28, metal: 0.30, tex: 'chitin', bumpScale: 0.026 });
    const palePlate = K.mat(0x6ea4c4, { rough: 0.34, metal: 0.24, tex: 'scalesFine' });
    const furnace = K.mat(0xff460c, { emissive: 0xff2800, emissiveIntensity: 1.35, rough: 0.22, tex: 'none' });
    const eyeM = K.mat(0xffee44, { emissive: 0xffbb00, emissiveIntensity: 1.10, tex: 'none' });

    // Tall rearing S-curved segmented arctic centipede body!
    const bodyPts = [
      [0, 1.96, 1.32], [0, 1.62, 1.12], [0, 1.14, 0.88], [0, 0.68, 0.54],
      [0, 0.48, 0.08], [0, 0.46, -0.44], [0, 0.44, -0.96], [0, 0.42, -1.46]
    ];
    K.add(rig.body, K.taperTube(bodyPts, 0.40, 0.28, 8, 16, { rings: 9, ringAmp: 0.12 }), iceBlue);

    bodyPts.forEach(([x, y, z], i) => {
      const r = 0.42 - i * 0.018;
      const rearing = i < 3;
      // Sculpted armored dorsal carapace plate on each segment
      K.add(rig.body, K.G.cyl(r * 0.94, r * 1.10, 0.30, 8), iceBlue,
        [x, y + 0.05, z], [Math.PI / 2 - (rearing ? 0.82 - i * 0.20 : 0.04), 0, 0], [1.22, 1.0, 0.72]);
      // Glowing molten-orange dorsal furnace heat-sail down the entire spine!
      K.add(rig.body, K.G.featherBlade(), furnace,
        [x, y + (rearing ? 0.16 : r * 0.92), z - (rearing ? 0.34 : 0.04)],
        [rearing ? -1.18 : -0.42, Math.PI / 2, 0], [0.48, 0.68 - i * 0.025, 0.52]);
      // Flared cobra-like segmented lateral thermal hood chevrons behind the head (NOT a round blue ball!)
      if (i === 1 || i === 2) {
        const wHood = i === 1 ? 0.92 : 0.72;
        for (const sx of [-1, 1]) {
          K.add(rig.body, K.G.featherBlade(), palePlate,
            [sx * 0.28, y + 0.06, z - 0.06], [0.18, sx * 0.35, -sx * 1.48], [0.56, wHood, 0.42]);
          K.add(rig.body, K.G.featherBlade(), furnace,
            [sx * 0.26, y + 0.06, z - 0.14], [0.18, sx * 0.35, -sx * 1.48], [0.36, wHood * 0.78, 0.28]);
        }
      }
      // Sharp articulated chitinous centipede legs along the flanks!
      if (i >= 2) {
        for (const sx of [-1, 1]) {
          const leg = K.taperTube([[0, 0, 0], [sx * 0.44, 0.14, 0.06], [sx * 0.68, -0.44, 0.10]], 0.068, 0.018, 4, 5);
          K.add(rig.body, leg, palePlate, [sx * r * 0.94, y - 0.04, z]);
        }
      }
    });

    // Articulated glowing-spined centipede tail!
    const tail = K.makeChain(5, 0.28, 0.06, 0.36, iceBlue, { dir: [0, -0.02, -1], spines: true, spineMat: furnace, tip: 'spikes', tipMat: furnace, name: 'tail' });
    tail.position.set(0, 0.42, -1.52);
    rig.body.add(tail); rig.tail = tail;

    // Fierce wide predator centipede head with 4 glowing eyes, jagged serrated mandibles & frost-antennae!
    const { head, jaw } = K.makeJawedHead({ scale: 0.84, skinMat: iceBlue, accentMat: furnace, eyeMat: eyeM, snoutLen: 0.62, hornStyle: 'none' });
    head.position.set(0, 2.06, 1.42);
    for (const sx of [-1, 1]) {
      // Secondary outer predator eyes
      K.addDetailedEye(head, 0.056, eyeM, [sx * 0.26, 0.18, 0.10], { slit: true, side: sx, rotY: sx * 0.55, hoodMat: iceBlue, lean: true });
      // Massive curved serrated chitin mandibles framing the lower jaw!
      K.add(jaw, K.taperTube([[sx * 0.18, 0.02, 0.18], [sx * 0.38, 0.02, 0.48], [sx * 0.18, -0.02, 0.74]], 0.072, 0.016, 5, 6), palePlate);
      // Swept-back sensory frost-antennae
      K.add(head, K.taperTube([[sx * 0.18, 0.22, 0.14], [sx * 0.42, 0.40, -0.14], [sx * 0.54, 0.34, -0.52]], 0.036, 0.010, 4, 6), furnace);
    }
    rig.body.add(head); rig.head = head; rig.jaw = jaw;
    rig.onUpdate = (t) => { furnace.emissiveIntensity = 1.25 + Math.sin(t * 4.2) * 0.30; };
    return K.finalize(rig, "Huge");
  };

  // 301: Revenant — vengeful rotting undead avenger in battered armor with burning white-hot eyes of retribution
  M["Revenant"] = (K) => K.buildHumanoid({
    name: "Revenant", size: "Medium", skinColor: 0x6e7468, armorColor: 0x3e4246, armorMetal: 0.65,
    clothColor: 0x4a2024, accentColor: 0xd8dee6, eyeColor: 0xffffff, cape: true, bareArms: true,
    armEnd: "claw", leftArmPose: [-0.85], rightArmPose: [-1.0], width: 1.02, heightMul: 1.06
  });

  // 302: Graveyard Revenant — towering moss-draped undead corpse merged with broken headstones & iron cemetery fencing!
  M["Graveyard Revenant"] = (K) => K.buildHumanoid({
    name: "Graveyard Revenant", size: "Medium", skinColor: 0x5c645a, armorColor: 0x686e68, armorRough: 0.92,
    clothColor: 0x364432, accentColor: 0x77ff77, eyeColor: 0x77ff77, pauldrons: true, bareArms: true,
    armEnd: "claw", width: 1.24, heightMul: 1.14,
    extraFn: (rig, torso) => {
      const stone = K.mat(0x7c827c, { rough: 0.95 });
      K.add(torso, K.G.box(0.45, 0.72, 0.14), stone, [-0.28, 0.85, -0.28], [0.1, 0.2, 0.18]);
      K.add(torso, K.G.box(0.38, 0.62, 0.12), stone, [0.32, 0.78, -0.26], [0.1, -0.2, -0.22]);
    }
  });

  // 303: Haunting Revenant — GARGANTUAN possessed ruined manor-house/crypt-gate animated by furious spectral spirit!
  M["Haunting Revenant"] = (K) => {
    const rig = K.createRig("Haunting Revenant");
    const stone = K.mat(0x4a4c54, { rough: 0.94 });
    const roof = K.mat(0x282634, { rough: 0.85 });
    const glow = K.mat(0x66ffaa, { emissive: 0x22dd88, emissiveIntensity: 1.25 });
    // Animated gothic manor-tower body with glowing window eyes & gaping portcullis maw!
    K.add(rig.body, K.G.box(2.2, 2.2, 1.8), stone, [0, 1.45, 0]);
    K.add(rig.body, K.G.cone(1.85, 1.45, 4), roof, [0, 3.25, 0], [0, Math.PI / 4, 0]);
    const head = K.grp('head'); head.position.set(0, 1.95, 0.94);
    K.add(head, K.G.box(0.42, 0.56, 0.08), glow, [-0.55, 0.15, 0]);
    K.add(head, K.G.box(0.42, 0.56, 0.08), glow, [0.55, 0.15, 0]);
    const jaw = K.grp('jaw'); jaw.position.set(0, -0.78, 0.02);
    K.add(jaw, K.G.box(0.88, 0.62, 0.12), glow, [0, 0, 0]);
    head.add(jaw); rig.body.add(head); rig.head = head; rig.jaw = jaw;
    const aL = K.makeLimb(1.85, 0.34, 0.24, stone, { end: 'claw', clawMat: roof, name: 'leftArm' });
    const aR = K.makeLimb(1.85, 0.34, 0.24, stone, { end: 'claw', clawMat: roof, name: 'rightArm' });
    aL.position.set(-1.25, 2.1, 0.2); aR.position.set(1.25, 2.1, 0.2);
    rig.body.add(aL, aR); rig.leftArm = aL; rig.rightArm = aR;
    return K.finalize(rig, "Gargantuan");
  };

  // 304: Roc — GARGANTUAN mythic mountain eagle with colossal sweeping feathered wings, golden hooked beak & elephant-snatching talons!
  M["Roc"] = (K) => {
    const rig = K.createRig("Roc");
    const plum = K.mat(0x6e4a2a, { rough: 0.78 });
    const crest = K.mat(0xd8b868, { rough: 0.72 });
    const beak = K.mat(0xe6b432, { rough: 0.35 });
    const eyeM = K.mat(0xffee22, { emissive: 0xffaa00, emissiveIntensity: 0.95 });
    rig.floating = true; rig.flyHeight = 0.85;
    K.add(rig.body, K.G.sphere(0.82, 12, 9), plum, [0, 1.45, 0], [0.22, 0, 0], [1.0, 0.92, 1.55]);
    const { head, jaw } = K.makeBeakedHead({ scale: 1.15, skinMat: crest, beakMat: beak, eyeMat: eyeM, crest: true, beakLen: 1.25 });
    head.position.set(0, 2.02, 1.05); rig.body.add(head); rig.head = head; rig.jaw = jaw;
    const wL = K.makeWing('feathered', 3.65, 1.65, plum, crest, -1);
    const wR = K.makeWing('feathered', 3.65, 1.65, plum, crest, 1);
    wL.position.set(-0.65, 1.75, 0.15); wR.position.set(0.65, 1.75, 0.15);
    rig.body.add(wL, wR); rig.leftWing = wL; rig.rightWing = wR;
    const lL = K.makeLimb(1.15, 0.20, 0.14, beak, { end: 'claw', name: 'leftLeg' });
    const lR = K.makeLimb(1.15, 0.20, 0.14, beak, { end: 'claw', name: 'rightLeg' });
    lL.position.set(-0.42, 1.15, -0.1); lR.position.set(0.42, 1.15, -0.1);
    rig.body.add(lL, lR); rig.leftLeg = lL; rig.rightLeg = lR;
    const tail = K.makeChain(3, 0.36, 0.55, 0.42, plum, { dir: [0, -0.1, -1], tip: 'fin', tipMat: crest, name: 'tail' });
    tail.position.set(0, 1.35, -1.05); rig.body.add(tail); rig.tail = tail;
    return K.finalize(rig, "Gargantuan");
  };

  // 305: Roper — ICONIC craggy sculpted stalagmite predator with ONE blazing slit eye, fanged cavity maw & SIX sinuous grasping tendrils
  M["Roper"] = (K) => {
    const rig = K.createRig("Roper");
    const stone = K.mat(0x5e5c58, { rough: 0.92, flat: true });
    const dark = K.mat(0x3a3438, { rough: 0.85 });
    const eyeM = K.mat(0xffcc22, { emissive: 0xff8800, emissiveIntensity: 1.1 });
    const toothM = K.mat(0xeee4cc, { rough: 0.32 });
    const stalGeo = K.lathe([[0.95, 0], [0.88, 0.55], [0.72, 1.25], [0.46, 1.95], [0.18, 2.45], [0.01, 2.68]], 14, { pleats: 7, pleatAmp: 0.12 });
    K.add(rig.body, stalGeo, stone);
    const head = K.grp('head'); head.position.set(0, 1.52, 0.56);
    K.addDetailedEye(head, 0.20, eyeM, [0, 0.22, 0.08], { slit: true });
    const jaw = K.grp('jaw'); jaw.position.set(0, -0.35, 0.12);
    K.add(jaw, K.G.torus(0.38, 0.09, 7, 14, Math.PI), dark, [0, -0.04, 0.08], [Math.PI / 2, 0, Math.PI]);
    for (let i = -3; i <= 3; i++) {
      K.add(head, K.G.cone(0.052, 0.20, 5), toothM, [i * 0.11, -0.22, 0.24], [Math.PI, 0, 0]);
      K.add(jaw, K.G.cone(0.048, 0.18, 5), toothM, [i * 0.11, 0.08, 0.22]);
    }
    head.add(jaw); rig.body.add(head); rig.head = head; rig.jaw = jaw;
    for (let i = 0; i < 6; i++) {
      const ang = ((i - 2.5) / 3) * 1.15;
      const tn = K.makeChain(6, 0.082, 0.022, 0.35, dark, { dir: [Math.sin(ang) * 0.72, 0.05 + (i % 2) * 0.18, Math.cos(ang) * 0.72], rings: true, name: 'roperTent_' + i });
      tn.position.set(Math.sin(ang) * 0.58, 0.96 + (i % 2) * 0.22, Math.cos(ang) * 0.58);
      rig.body.add(tn); rig.tentacles.push(tn);
    }
    return K.finalize(rig, "Large");
  };

  // 306: Rust Monster — ICONIC rust-orange armored armadillo-insectoid with TWO feathery metal-corroding antennae & propeller tail!
  M["Rust Monster"] = (K) => K.buildQuadruped({
    name: "Rust Monster", size: "Medium", skinColor: 0xb45628, accentColor: 0x7c3618, eyeColor: 0x221a14,
    rough: 0.62, width: 0.92, length: 1.55, legLen: 0.72, footEnd: "claw", armorPlates: true,
    hornStyle: "none", snoutLen: 0.55, tailSegs: 5, tailTip: "fin",
    extraFn: (rig) => {
      // Two iconic feathery orange rust-antennae!
      const antM = K.mat(0xd87438, { rough: 0.7 });
      for (const sx of [-1, 1]) {
        const ant = K.makeChain(5, 0.04, 0.018, 0.24, antM, { dir: [sx * 0.38, 0.35, 0.75], spines: true, spineMat: antM, name: 'rustAnt_' + sx });
        ant.position.set(sx * 0.16, 0.14, 0.58);
        rig.head.add(ant); rig.tentacles.push(ant);
      }
    }
  });

})(window);
