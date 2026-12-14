/* ============================================================================
   Procedural 3D Monster Models: H – L (38 Monsters, #184–#221)
   Every monster has its own individually specified silhouette & anatomy.
   ============================================================================ */
(function (global) {
  'use strict';
  const M = global.MONSTER_MODELS = global.MONSTER_MODELS || {};

  // 184: Harpy — winged avian crone with wide dark feathered wings, raptor talons & wild windblown hair
  M["Harpy"] = (K) => K.buildHumanoid({
    name: "Harpy", size: "Medium", skinColor: 0xb49680, armorColor: 0x685444, clothColor: 0x4c3c30,
    accentColor: 0xc29e44, eyeColor: 0xffee33, hairColor: 0x382820, bareArms: true, armEnd: "claw",
    footEnd: "claw", digitigrade: true, wings: "feathered", wingSpan: 2.3, wingColor: 0x5c4636, wingBoneColor: 0x3c2c20,
    floating: true, flyHeight: 0.45, width: 0.90, heightMul: 0.96
  });

  // 185: Hell Hound — sleek charcoal-black infernal mastiff with glowing ember ribs, blazing spine & fiery eyes
  M["Hell Hound"] = (K) => K.buildQuadruped({
    name: "Hell Hound", size: "Medium", skinColor: 0x241c1c, accentColor: 0xff5514, eyeColor: 0xffaa22,
    emissive: 0x440c02, width: 0.88, length: 1.58, legLen: 0.82, footEnd: "paw",
    hornStyle: "ears", snoutLen: 0.82, tailSegs: 5, tailTip: "flame", tailSpines: true
  });

  // 186: Helmed Horror — hovering jagged gothic steel plate armor radiating violet arcane fire, sword & tower shield
  M["Helmed Horror"] = (K) => K.buildHumanoid({
    name: "Helmed Horror", size: "Medium", helm: "horned", helmColor: 0x323642, helmMetal: 0.9, hornColor: 0x646c80,
    skinColor: 0x161420, armorColor: 0x3c4252, armorMetal: 0.9, armorRough: 0.22, clothColor: 0x4a1e6e,
    accentColor: 0xaa55ff, eyeColor: 0xcc66ff, cape: true, pauldrons: true, spikedPauldrons: true,
    rightWeapon: "longsword", weaponColor: 0xbb66ff, weaponGlow: 0x8822ee, leftWeapon: "shield", leftWeaponColor: 0x343a4a,
    floating: true, flyHeight: 0.42, width: 1.14, heightMul: 1.08
  });

  // 187: Hezrou — bloated amphibious toad-like abyssal brute with spiked back ridge, huge maw & stubby horned head
  M["Hezrou"] = (K) => K.buildHumanoid({
    name: "Hezrou", size: "Large", headType: "beast", hornStyle: "finCrest", snoutLen: 0.62,
    skinColor: 0x465c42, armorColor: 0x384c34, clothColor: 0x263624, accentColor: 0x7ca248, eyeColor: 0xffaa22,
    bellyBulge: true, hunch: 0.28, bareArms: true, armEnd: "claw", footEnd: "claw",
    tail: true, tailSpines: true, width: 1.48, heightMul: 1.04
  });

  // 188: Hill Giant — towering hulking wide-shouldered hill giant brute in tattered hide harness & pelt loincloth lugging a gnarled tree-trunk club!
  M["Hill Giant"] = (K) => K.buildHumanoid({
    name: "Hill Giant", size: "Huge", skinColor: 0xb68a6a, skinTex: "skinSmooth",
    armorColor: 0xb08262, armorMetal: 0.02, armorRough: 0.72, armorTex: "skinSmooth",
    clothColor: 0x543a24, accentColor: 0x6c4c2e, eyeColor: 0x38281c, hairColor: 0x3e2616,
    tusks: true, bellyBulge: true, bareArms: true, footEnd: "foot",
    rightWeapon: "greatclub", weaponColor: 0x5c3e20, weaponScale: 1.18,
    width: 1.32, heightMul: 1.18, headScale: 1.08, armLenMul: 1.12,
    extraFn: (rig, torso, ctx) => {
      // Diagonal hide baldric strap & shaggy fur shoulder pelt so torso reads muscular & dressed!
      const pelt = K.mat(0x5a3e24, { rough: 0.90, tex: 'fur' });
      const strap = K.mat(0x3a2618, { rough: 0.85, tex: 'hide' });
      K.add(torso, K.G.box(0.16, 1.02, 0.56), strap, [0, 0.52, 0.04], [0, 0, -0.58]);
      K.add(torso, K.G.domedShell(0.32), pelt, [-0.46, 0.72, -0.04], [0, 0, 0.35], [1.15, 0.62, 1.1]);
      // Rough patchwork fur loincloth apron hanging from belt
      K.add(torso, K.G.box(0.62, 0.52, 0.14), pelt, [0, -0.18, 0.28], [-0.10, 0, 0]);
      K.add(torso, K.G.box(0.58, 0.50, 0.14), pelt, [0, -0.18, -0.26], [0.12, 0, 0]);
    }
  });

  // 189: Hippogriff — noble chestnut horse hindquarters fused with golden eagle forequarters, wings & hooked beak
  M["Hippogriff"] = (K) => K.buildQuadruped({
    name: "Hippogriff", size: "Large", headType: "beak", crest: true,
    skinColor: 0x8c5c34, accentColor: 0xdca840, eyeColor: 0xffbb22,
    width: 0.96, length: 1.72, legLen: 0.98, footEnd: "hoof",
    wings: "feathered", wingSpan: 2.45, wingColor: 0xa47442, tailSegs: 4, tailTip: "none"
  });

  // 190: Hobgoblin Warrior — disciplined crimson-skinned legionnaire in banded iron armor with longsword & shield
  M["Hobgoblin Warrior"] = (K) => K.buildHumanoid({
    name: "Hobgoblin Warrior", size: "Medium", helm: "knight", helmColor: 0x585250, helmMetal: 0.72,
    skinColor: 0xb85234, armorColor: 0x5c241c, armorMetal: 0.55, clothColor: 0x3c1814, accentColor: 0xc29840,
    eyeColor: 0xffee33, ears: "pointed", rightWeapon: "longsword", leftWeapon: "shield", leftWeaponColor: 0x721c18, width: 1.02, heightMul: 1.02
  });

  // 191: Hobgoblin Captain — officer in crested steel kabuto-helm & crimson battle-mantle wielding a heavy greatsword
  M["Hobgoblin Captain"] = (K) => K.buildHumanoid({
    name: "Hobgoblin Captain", size: "Medium", helm: "horned", helmColor: 0x423c3c, hornColor: 0xdca838,
    skinColor: 0xb4482c, armorColor: 0x741c18, armorMetal: 0.72, clothColor: 0x321010, accentColor: 0xe6b842,
    eyeColor: 0xffdd22, cape: true, pauldrons: true, rightWeapon: "greatsword", width: 1.08, heightMul: 1.06
  });

  // 192: Hobgoblin Warlord — imposing iron-crowned general in ornate layered scarlet plate with banner-cloak, blade & shield
  M["Hobgoblin Warlord"] = (K) => K.buildHumanoid({
    name: "Hobgoblin Warlord", size: "Medium", helm: "crown", helmColor: 0xe8b840,
    skinColor: 0xa83c24, armorColor: 0x621414, armorMetal: 0.85, clothColor: 0x260c0e, accentColor: 0xf0c848,
    eyeColor: 0xffcc22, cape: true, collar: true, pauldrons: true, spikedPauldrons: true,
    rightWeapon: "longsword", weaponColor: 0xe6eef6, leftWeapon: "shield", leftWeaponColor: 0x621414, width: 1.16, heightMul: 1.12
  });

  // 193: Homunculus — tiny bat-winged alchemical clay-flesh familiar with bulbous glowing eyes & barbed tail
  M["Homunculus"] = (K) => K.buildHumanoid({
    name: "Homunculus", size: "Tiny", skinColor: 0x9c8674, armorColor: 0x867262, clothColor: 0x625246,
    accentColor: 0x78e8a2, eyeColor: 0x77ffaa, bareArms: true, armEnd: "claw", footEnd: "claw",
    wings: "bat", wingSpan: 1.55, wingColor: 0x6e584a, tail: true, tailTip: "stinger",
    floating: true, flyHeight: 0.52, headScale: 1.32, width: 0.85, heightMul: 0.78
  });

  // 194: Hook Horror — ICONIC towering vulture-beaked insectoid carapace beast with MASSIVE curved scythe-hook arms!
  M["Hook Horror"] = (K) => K.buildHumanoid({
    name: "Hook Horror", size: "Large", headType: "beak", skinColor: 0x525864, skinRough: 0.45,
    armorColor: 0x3c424e, armorMetal: 0.25, clothColor: 0x2c303a, accentColor: 0x9aa2aa, eyeColor: 0xffee44,
    hunch: 0.26, armEnd: "hook", armLenMul: 1.35, footEnd: "claw", digitigrade: true, width: 1.32, heightMul: 1.14,
    extraFn: (rig, torso, ctx) => {
      // Domed armored insectoid back shell
      K.add(torso, K.G.sphere(0.55, 10, 8), ctx.armor, [0, 0.48, -0.22], null, [1.1, 1.15, 0.8]);
    }
  });

  // 195: Horned Devil — massive winged crimson pit-enforcer with curling horns, blazing barbed pitchfork & spiked tail
  M["Horned Devil"] = (K) => K.buildHumanoid({
    name: "Horned Devil", size: "Large", skinColor: 0x9c201c, armorColor: 0x4c1816, clothColor: 0x2c1010,
    accentColor: 0xd8a840, eyeColor: 0xffdd22, horns: true, hornScale: 1.65, hornColor: 0x201412,
    bareArms: true, armEnd: "claw", footEnd: "hoof", digitigrade: true,
    wings: "bat", wingSpan: 2.55, wingColor: 0x621614, wingBoneColor: 0x8a1c18,
    rightWeapon: "pitchfork", weaponColor: 0xff6622, weaponGlow: 0xdd2200,
    tail: true, tailSpines: true, tailTip: "spikes", width: 1.24, heightMul: 1.16
  });

  // 196: Hydra — ICONIC multi-headed swamp dragon-serpent with sculpted body & FIVE sinuous S-curved necks + snapping fanged heads!
  M["Hydra"] = (K) => {
    const rig = K.createRig("Hydra");
    const hide = K.mat(0x326244, { rough: 0.46, metal: 0.12, tex: 'scalesLarge' });
    const limbHide = K.mat(0x326244, { rough: 0.48, metal: 0.10, tex: 'scalesFine' });
    const belly = K.mat(0x8cb076, { rough: 0.50, tex: 'belly' });
    const crest = K.mat(0x1c3c2a, { rough: 0.42, tex: 'scalesFine' });
    const eyeM = K.mat(0xffcc22, { emissive: 0xff9900, emissiveIntensity: 1.05, rough: 0.12, tex: 'none' });
    K.add(rig.body, K.G.torsoDragon(), hide, [0, 0.98, 0], [Math.PI / 2, 0, 0], [1.42, 1.32, 1.24]);
    for (let i = 0; i < 5; i++) {
      K.add(rig.body, K.G.torus(0.58, 0.075, 5, 10, Math.PI), belly, [0, 0.72, 0.68 - i * 0.34], [0.1, 0, Math.PI]);
    }
    const legCoords = [[-0.78, 0.66], [0.78, 0.66], [-0.74, -0.74], [0.74, -0.74]];
    legCoords.forEach(([lx, lz], i) => {
      const lg = K.makeLimb(0.94, 0.22, 0.13, limbHide, { smoothLeg: true, end: 'claw', clawMat: crest, haunch: true, bendZ: i < 2 ? 0.10 : -0.12, restRot: i < 2 ? [0.22, 0, 0] : [0, 0, 0], name: 'hLeg_' + i });
      lg.position.set(lx, 0.86, lz); rig.body.add(lg);
      if (i === 0) rig.leftArm = lg; else if (i === 1) rig.rightArm = lg;
      else if (i === 2) rig.leftLeg = lg; else rig.rightLeg = lg;
    });
    for (let i = 0; i < 5; i++) {
      const spread = (i - 2) * 0.46;
      const hOff = (2 - Math.abs(i - 2)) * 0.28;
      // Outer holder preserves fanned-out spread angles while animations.js animates inner nk cleanly!
      const nkHolder = K.grp('hydraHolder_' + i);
      nkHolder.position.set(spread * 0.56, 1.18, 0.86);
      nkHolder.rotation.set(0.14, spread * 0.38, -spread * 0.18);
      const nk = K.grp('hydraNeck_' + i);
      nkHolder.add(nk);
      const neckGeo = K.taperTube([[0, -0.08, -0.06], [spread * 0.14, 0.55 + hOff * 0.4, 0.35], [-spread * 0.06, 1.12 + hOff * 0.8, 0.18], [0, 1.55 + hOff, 0.46]], 0.22, 0.13, 6, 8, { rings: 4, ringAmp: 0.04 });
      K.add(nk, neckGeo, limbHide);
      const { head, jaw } = K.makeJawedHead({ scale: 0.72, skinMat: limbHide, accentMat: crest, tongueMat: crest, eyeMat: eyeM, hornStyle: 'finCrest', snoutLen: 0.86, teeth: 3, leanEyes: true });
      head.position.set(0, 1.55 + hOff, 0.48);
      nk.add(head);
      rig.body.add(nkHolder);
      if (i === 2) { rig.neck = nk; rig.head = head; rig.jaw = jaw; } else rig.extraHeads.push(nk);
    }
    const tail = K.makeChain(3, 0.34, 0.06, 0.72, limbHide, { dir: [0, -0.08, -1], spines: true, spineMat: crest, tip: 'fin', tipMat: crest, name: 'tail' });
    tail.position.set(0, 0.90, -1.10); rig.body.add(tail); rig.tail = tail;
    return K.finalize(rig, "Huge");
  };

  // 197: Ice Devil — towering crystalline mantis-insect devil with icy translucent carapace, frosted spear & barbed tail
  M["Ice Devil"] = (K) => K.buildHumanoid({
    name: "Ice Devil", size: "Large", skinColor: 0x8cc8e6, skinRough: 0.22, skinMetal: 0.25,
    armorColor: 0x5ea2cc, armorRough: 0.18, armorMetal: 0.35, clothColor: 0x346488, accentColor: 0xd8f8ff,
    eyeColor: 0x55ffff, hunch: 0.22, armEnd: "claw", footEnd: "claw", digitigrade: true,
    rightWeapon: "spear", weaponColor: 0xaaf4ff, weaponGlow: 0x44ccff,
    tail: true, tailSegs: 6, tailSpines: true, tailTip: "spikes", width: 1.10, heightMul: 1.24,
    extraFn: (rig, torso, ctx) => {
      // Insectoid antennae & crystalline ice back-shards
      for (const sx of [-1, 1]) {
        K.add(rig.head, K.G.cyl(0.015, 0.03, 0.65, 5), ctx.accent, [sx * 0.14, 0.48, 0.15], [0.45, 0, -sx * 0.4]);
        K.add(torso, K.G.cone(0.10, 0.55, 4), ctx.accent, [sx * 0.30, 0.72, -0.25], [-0.55, 0, -sx * 0.3]);
      }
    }
  });

  // 198: Imp — tiny mischievous crimson winged devil with curved horns, wide bat wings & scorpion-stinger tail
  M["Imp"] = (K) => K.buildHumanoid({
    name: "Imp", size: "Tiny", skinColor: 0xaa2422, armorColor: 0x8a1a18, clothColor: 0x4c1010,
    accentColor: 0xffaa22, eyeColor: 0xffee22, horns: true, hornScale: 1.0, bareArms: true,
    armEnd: "claw", footEnd: "claw", wings: "bat", wingSpan: 1.75, wingColor: 0x5c1414,
    tail: true, tailTip: "stinger", floating: true, flyHeight: 0.62, headScale: 1.25, width: 0.82, heightMul: 0.80
  });

  // 199: Incubus — seductive dark-winged horned fiend in aristocratic velvet cloak with glowing violet aura
  M["Incubus"] = (K) => K.buildHumanoid({
    name: "Incubus", size: "Medium", skinColor: 0xc29298, armorColor: 0x2a1828, clothColor: 0x5c1428,
    accentColor: 0xd8a848, eyeColor: 0xff44aa, hairColor: 0x1c141c, horns: true, hornScale: 0.82,
    cape: true, collar: true, wings: "bat", wingSpan: 2.0, wingColor: 0x2c1220, wingBoneColor: 0x4e1a2c,
    tail: true, tailTip: "spade", width: 0.96, heightMul: 1.06
  });

  // 200: Intellect Devourer — ICONIC sculpted deeply folded brain on four articulated clawed feline legs
  M["Intellect Devourer"] = (K) => {
    const rig = K.createRig("Intellect Devourer");
    const brain = K.mat(0xd88c98, { rough: 0.38 });
    const fold = K.mat(0xb26674, { rough: 0.44 });
    const legM = K.mat(0x9e6672, { rough: 0.48 });
    const clawM = K.mat(0x281c22, { rough: 0.30 });
    K.add(rig.body, K.G.brainLobe(0.44), brain, [-0.14, 0.72, 0], null, [0.95, 0.90, 1.35]);
    K.add(rig.body, K.G.brainLobe(0.44), fold, [0.14, 0.72, 0], [0, Math.PI, 0], [0.95, 0.90, 1.35]);
    const coords = [[-0.28, 0.32], [0.28, 0.32], [-0.28, -0.34], [0.28, -0.34]];
    coords.forEach(([lx, lz], i) => {
      const lg = K.makeLimb(0.58, 0.088, 0.055, legM, { end: 'claw', clawMat: clawM, bendAngle: i < 2 ? -0.25 : 0.32, name: 'idLeg_' + i });
      lg.position.set(lx, 0.58, lz); rig.body.add(lg);
      if (i === 0) rig.leftArm = lg; else if (i === 1) rig.rightArm = lg;
      else if (i === 2) rig.leftLeg = lg; else rig.rightLeg = lg;
    });
    rig.head = rig.body;
    return K.finalize(rig, "Tiny");
  };

  // 201: Invisible Stalker — eerie barely-visible shimmering air-distortion humanoid silhouette with swirling wind rings
  M["Invisible Stalker"] = (K) => K.buildHumanoid({
    name: "Invisible Stalker", size: "Medium", ghostly: true, faceless: true, lowerBody: "ghostTail", flyHeight: 0.48,
    skinColor: 0xd8ecfa, skinEmissive: 0x6699bb, armorColor: 0xb8d8ee, clothColor: 0x98c0dd, accentColor: 0xffffff,
    armEnd: "claw", width: 0.96, heightMul: 1.10,
    extraFn: (rig, torso) => {
      const wRing = K.mat(0xcceeff, { transparent: true, opacity: 0.38, emissive: 0x88ccff, emissiveIntensity: 0.5 });
      K.add(torso, K.G.torus(0.58, 0.025, 6, 18), wRing, [0, 0.45, 0], [Math.PI / 2 + 0.25, 0, 0]);
      K.add(torso, K.G.torus(0.42, 0.02, 6, 18), wRing, [0, 0.88, 0], [Math.PI / 2 - 0.2, 0, 0]);
    }
  });

  // 202: Iron Golem — towering riveted dark-iron juggernaut with glowing furnace chest grille, helm visor & sword-blade arm!
  M["Iron Golem"] = (K) => K.buildHumanoid({
    name: "Iron Golem", size: "Large", helm: "knight", helmColor: 0x464c56, helmMetal: 0.92,
    skinColor: 0x3c424c, skinMetal: 0.92, skinRough: 0.28, armorColor: 0x4e5662, armorMetal: 0.92, armorRough: 0.26,
    clothColor: 0x2c3038, accentColor: 0xff6618, eyeColor: 0xff8822, pauldrons: true, spikedPauldrons: true,
    rightWeapon: "greatsword", weaponColor: 0xaab4c0, width: 1.52, heightMul: 1.18,
    extraFn: (rig, torso) => {
      K.add(torso, K.G.box(0.48, 0.28, 0.08), K.mat(0xff5510, { emissive: 0xff3300, emissiveIntensity: 1.1 }), [0, 0.48, 0.36]);
    }
  });

  // 203: Jackalwere — lithe sandy jackal-headed trickster in desert scarf wielding a curved scimitar
  M["Jackalwere"] = (K) => K.buildHumanoid({
    name: "Jackalwere", size: "Medium", headType: "beast", hornStyle: "ears", snoutLen: 0.86,
    skinColor: 0x8a6e48, armorColor: 0x624e34, clothColor: 0x9c3824, accentColor: 0xd8a842, eyeColor: 0xffdd22,
    digitigrade: true, footEnd: "paw", rightWeapon: "scimitar", tail: true, width: 0.88, heightMul: 1.0
  });

  // 204: Kenku — hunched black-feathered raven-headed rogue in hooded cloak with crooked eldritch dagger
  M["Kenku"] = (K) => K.buildHumanoid({
    name: "Kenku", size: "Medium", headType: "beak", skinColor: 0x22242c, armorColor: 0x3e322a,
    clothColor: 0x2a242c, accentColor: 0x5c5e68, eyeColor: 0xffcc22, footEnd: "claw", digitigrade: true,
    cape: true, hunch: 0.18, rightWeapon: "dagger", weaponColor: 0xaa66ff, weaponGlow: 0x7722dd,
    leftWeapon: "bow", width: 0.86, heightMul: 0.88
  });

  // 205: Knight — shining silver-plate cavalier with sculpted pointed front T-visor helm, gilded heraldic surcoat breastplate, cape & two-handed greatsword!
  M["Knight"] = (K) => K.buildHumanoid({
    name: "Knight", size: "Medium", helm: "knight", helmColor: 0xb0bac6, helmMetal: 0.88, plumeColor: 0x224a88,
    skinColor: 0xc8a082, armorColor: 0xa6b0bc, armorMetal: 0.88, armorRough: 0.24, clothColor: 0x224a88,
    accentColor: 0xe2b846, eyeColor: 0x161a24, cape: true, pauldrons: true,
    rightWeapon: "greatsword", weaponColor: 0xd8e2ee, width: 1.08, heightMul: 1.06,
    extraFn: (rig, torso, ctx) => {
      // Unmistakable front-facing royal-blue heraldic chest surcoat panel + gilded cross emblem!
      K.add(torso, K.G.box(0.32, 0.54, 0.06), ctx.cloth, [0, 0.44, 0.25]);
      K.add(torso, K.G.box(0.065, 0.42, 0.075), ctx.accent, [0, 0.44, 0.26]);
      K.add(torso, K.G.box(0.24, 0.065, 0.075), ctx.accent, [0, 0.50, 0.26]);
    }
  });

  // 206: Questing Knight — radiant gilded paladin-champion with golden winged helm, glowing sun-greatsword & flowing white cloak
  M["Questing Knight"] = (K) => K.buildHumanoid({
    name: "Questing Knight", size: "Medium", helm: "horned", helmColor: 0xd8b042, helmMetal: 0.9, hornColor: 0xf4ece0,
    skinColor: 0xc8a488, armorColor: 0xd6dce4, armorMetal: 0.9, armorRough: 0.2, clothColor: 0xf2ece0,
    accentColor: 0xf4c842, eyeColor: 0xffe877, cape: true, collar: true, pauldrons: true, halo: true,
    rightWeapon: "greatsword", weaponColor: 0xffee88, weaponGlow: 0xffbb22, weaponScale: 1.15, width: 1.14, heightMul: 1.12
  });

  // 207: Kobold Warrior — small scrappy reddish-scaled draconic trapper with snout, tail & jagged dagger
  M["Kobold Warrior"] = (K) => K.buildHumanoid({
    name: "Kobold Warrior", size: "Small", headType: "beast", hornStyle: "swept", hornLen: 0.45, snoutLen: 0.72,
    skinColor: 0x9c4228, armorColor: 0x5c422c, clothColor: 0x463222, accentColor: 0xc88440, eyeColor: 0xffee22,
    digitigrade: true, footEnd: "claw", hunch: 0.20, rightWeapon: "dagger", tail: true, tailTip: "none",
    width: 0.78, heightMul: 0.74
  });

  // 208: Winged Kobold — agile ochre-scaled urd kobold with oversized leathery bat wings & serrated blade
  M["Winged Kobold"] = (K) => K.buildHumanoid({
    name: "Winged Kobold", size: "Small", headType: "beast", hornStyle: "swept", hornLen: 0.55, snoutLen: 0.72,
    skinColor: 0xb45e28, armorColor: 0x6c4c28, clothColor: 0x48321e, accentColor: 0xe0a238, eyeColor: 0xffee33,
    digitigrade: true, footEnd: "claw", wings: "bat", wingSpan: 1.85, wingColor: 0x7c3e20,
    rightWeapon: "scimitar", tail: true, floating: true, flyHeight: 0.55, width: 0.80, heightMul: 0.76
  });

  // 209: Kraken — COLOSSAL sculpted deep-sea leviathan with glossy fluted mantle dome, lateral arrowhead fins, living slit eyes, hooked beak & 10 sinuous sweeping barbed tentacles (under 7k tris!)
  M["Kraken"] = (K) => {
    const rig = K.createRig("Kraken");
    const hide = K.mat(0x1b4c54, { rough: 0.24, metal: 0.18, tex: 'hide', bumpScale: 0.045 });
    const belly = K.mat(0x5a9490, { rough: 0.30, tex: 'hide' });
    const spineM = K.mat(0x102830, { rough: 0.28, tex: 'chitin' });
    const suckerM = K.mat(0x98c8c0, { rough: 0.22, tex: 'none' });
    const eyeM = K.mat(0xffbb22, { emissive: 0xff8800, emissiveIntensity: 1.15, rough: 0.10, tex: 'none' });
    const mantle = K.paintVerts(K.lathe([[0.75, 0], [1.05, 0.55], [1.18, 1.25], [0.92, 2.05], [0.46, 2.75], [0.01, 3.35]], 13, { pleats: 8, pleatAmp: 0.07 }), { top: 0xffffff, bot: 0x86a8a8, inPlace: true });
    K.add(rig.body, mantle, hide, [0, 0.95, -0.15], [-0.28, 0, 0]);
    for (const sx of [-1, 1]) {
      K.add(rig.body, K.G.featherBlade(), hide, [sx * 0.72, 2.65, -0.78], [-0.3, sx * 0.3, -sx * 1.1], [1.25, 1.65, 0.6]);
    }
    for (let i = 0; i < 6; i++) {
      K.addCurvedHorn(rig.body, 'swept', 0.65, 0.14, spineM, [0, 1.7 + i * 0.36, -0.68 - i * 0.14], i % 2 ? 1 : -1);
    }
    const head = K.grp('head'); head.position.set(0, 1.28, 0.90);
    K.addDetailedEye(head, 0.24, eyeM, [-0.52, 0.25, 0.08], { slit: true });
    K.addDetailedEye(head, 0.24, eyeM, [0.52, 0.25, 0.08], { slit: true });
    K.add(head, K.taperTube([[0, -0.05, 0], [0, -0.14, 0.45], [0, -0.38, 0.65]], 0.28, 0.03, 6, 7), spineM);
    rig.body.add(head); rig.head = head;
    // 10 sweeping organically curved TaperTube tentacles with suction cups & barbed tips (clean ~350 tris each!)
    for (let i = 0; i < 10; i++) {
      const ang = (i / 10) * Math.PI * 2;
      const ca = Math.cos(ang), sa = Math.sin(ang);
      const lift = 0.28 + (i % 3) * 0.42;
      const tn = K.grp('krakenTent_' + i);
      tn.position.set(ca * 0.76, 0.86, sa * 0.76);
      const pts = [
        [0, 0, 0],
        [ca * 0.95, 0.12 + lift * 0.35, sa * 0.95],
        [ca * 1.95, 0.45 + lift * 0.85, sa * 1.95],
        [ca * 2.85, 0.10 + lift * 0.55, sa * 2.85],
        [ca * 3.35, 0.65 + lift * 0.95, sa * 3.35]
      ];
      K.add(tn, K.taperTube(pts, 0.24, 0.035, 6, 9, { rings: 5, ringAmp: 0.07 }), i % 2 === 0 ? hide : belly);
      for (let s = 1; s <= 3; s++) {
        const p = pts[s];
        K.add(tn, K.G.sphere(0.085 - s * 0.015, 5, 4), suckerM, [p[0], p[1] - 0.10, p[2]]);
      }
      if (i < 4) {
        const pEnd = pts[4];
        K.add(tn, K.G.curvedClaw(), spineM, pEnd, [0.4, ang, 0], [0.55, 0.55, 0.55]);
      }
      rig.body.add(tn); rig.tentacles.push(tn);
    }
    return K.finalize(rig, "Gargantuan");
  };

  // 210: Kuo-toa — amphibious fish-headed Underdark humanoid with bulbous staring eyes, dorsal fin, spear & sticky shield
  M["Kuo-toa"] = (K) => K.buildHumanoid({
    name: "Kuo-toa", size: "Medium", skinColor: 0x628c88, skinRough: 0.32, armorColor: 0x4c584e,
    clothColor: 0x36463c, accentColor: 0x98b490, eyeColor: 0xffee33, footEnd: "claw",
    rightWeapon: "spear", leftWeapon: "shield", leftWeaponColor: 0x5c4c34, width: 0.98, heightMul: 0.94,
    extraFn: (rig, torso, ctx) => {
      K.add(rig.head, K.G.sphere(0.11, 8, 6), K.mat(0xffee44, { emissive: 0xccaa11, emissiveIntensity: 0.6 }), [-0.20, 0.18, 0.18]);
      K.add(rig.head, K.G.sphere(0.11, 8, 6), K.mat(0xffee44, { emissive: 0xccaa11, emissiveIntensity: 0.6 }), [0.20, 0.18, 0.18]);
      K.add(torso, K.G.cone(0.10, 0.52, 4), ctx.skin, [0, 0.58, -0.25], [-0.8, 0, 0], [0.25, 1, 1.4]);
    }
  });

  // 211: Kuo-toa Whip — zealot fish-priest in shell-beaded vestments wielding the iconic Kuo-toa Pincer Staff!
  M["Kuo-toa Whip"] = (K) => K.buildHumanoid({
    name: "Kuo-toa Whip", size: "Medium", skinColor: 0x527c84, skinRough: 0.30, armorColor: 0x3c5264,
    clothColor: 0x2a3c4e, accentColor: 0x66e8d8, eyeColor: 0xffee22, lowerBody: "robe",
    rightWeapon: "pincerStaff", weaponColor: 0xb8c4cc, width: 1.0, heightMul: 0.98,
    extraFn: (rig) => {
      K.add(rig.head, K.G.sphere(0.12, 8, 6), K.mat(0xffee44, { emissive: 0xccaa11, emissiveIntensity: 0.65 }), [-0.20, 0.18, 0.18]);
      K.add(rig.head, K.G.sphere(0.12, 8, 6), K.mat(0xffee44, { emissive: 0xccaa11, emissiveIntensity: 0.65 }), [0.20, 0.18, 0.18]);
    }
  });

  // 212: Kuo-toa Monitor — muscular bare-fisted shock-monk fishman with crackling lightning gauntlets & crest fin
  M["Kuo-toa Monitor"] = (K) => K.buildHumanoid({
    name: "Kuo-toa Monitor", size: "Medium", skinColor: 0x3c6878, skinRough: 0.28, armorColor: 0x2c4858,
    clothColor: 0x48325c, accentColor: 0x55ccff, eyeColor: 0x66eeff, bareArms: true, armEnd: "claw",
    width: 1.12, heightMul: 1.02, leftArmPose: [-0.95], rightArmPose: [-1.15],
    extraFn: (rig) => {
      const bolt = K.mat(0x55ccff, { emissive: 0x2299ff, emissiveIntensity: 1.0 });
      K.add(rig.leftArm, K.G.torus(0.16, 0.03, 6, 12), bolt, [0, -0.72, 0], [Math.PI / 2, 0, 0]);
      K.add(rig.rightArm, K.G.torus(0.16, 0.03, 6, 12), bolt, [0, -0.72, 0], [Math.PI / 2, 0, 0]);
    }
  });

  // 213: Kuo-toa Archpriest — mitred sea-god high priest with coral crown, glowing lightning scepter & flowing kelp mantle
  M["Kuo-toa Archpriest"] = (K) => K.buildHumanoid({
    name: "Kuo-toa Archpriest", size: "Medium", helm: "mitre", helmColor: 0x326a74, skinColor: 0x4c7e82, skinRough: 0.28,
    armorColor: 0x2c5664, clothColor: 0x1e3c4c, accentColor: 0x66ffee, eyeColor: 0xffee33,
    lowerBody: "robe", cape: true, collar: true,
    rightWeapon: "staff", weaponColor: 0x66e8ff, weaponGlow: 0x22bbff, leftWeapon: "orb", leftWeaponColor: 0x55ffee, leftWeaponGlow: 0x22ddcc,
    width: 1.06, heightMul: 1.08
  });

  // 214: Lamia — desert lioness lower body fused with an aristocratic dark-eyed fiendish torso & golden jewelry
  M["Lamia"] = (K) => K.buildHumanoid({
    name: "Lamia", size: "Large", lowerBody: "lamia", horseColor: 0xc29452,
    skinColor: 0xc49876, armorColor: 0x6e2038, clothColor: 0x8a2842, accentColor: 0xebc248, eyeColor: 0xffaa22,
    hairColor: 0x261a18, helm: "crown", helmColor: 0xebc248, bareArms: true, armEnd: "claw",
    rightWeapon: "dagger", width: 1.0, heightMul: 1.02
  });

  // 215: Larva — grotesque pale-yellow maggot body with a tormented humanoid head at the front!
  M["Larva"] = (K) => {
    const rig = K.createRig("Larva");
    const grub = K.mat(0xc8b482, { rough: 0.55 });
    const face = K.mat(0xaa9278, { rough: 0.72 });
    const eyeM = K.mat(0x281818, { rough: 0.3 });
    const segs = K.makeChain(6, 0.34, 0.14, 0.30, grub, { dir: [0, -0.05, -1], rings: true, name: 'tail' });
    segs.position.set(0, 0.36, 0.35); rig.body.add(segs); rig.tail = segs;
    const { head, jaw } = K.makeHumanoidHead({ scale: 1.0, skinMat: face, eyeMat: eyeM });
    head.position.set(0, 0.42, 0.52); rig.body.add(head); rig.head = head; rig.jaw = jaw;
    return K.finalize(rig, "Medium");
  };

  // 216: Swarm of Larvae — writhing knot of 7 pale screaming soul-maggots
  M["Swarm of Larvae"] = (K) => {
    const rig = K.createRig("Swarm of Larvae");
    const grub = K.mat(0xc2ac7a, { rough: 0.58 });
    const face = K.mat(0x9e846c, { rough: 0.72 });
    for (let i = 0; i < 7; i++) {
      const ang = (i / 7) * Math.PI * 2;
      const g = K.grp('larva_' + i);
      g.position.set(Math.cos(ang) * 0.52, 0.18 + (i % 2) * 0.12, Math.sin(ang) * 0.52);
      g.rotation.y = ang + 1.0;
      K.add(g, K.G.cyl(0.14, 0.12, 0.65, 7), grub, [0, 0, 0], [Math.PI / 2, 0, 0]);
      K.add(g, K.G.sphere(0.16, 7, 6), face, [0, 0.04, 0.34]);
      rig.body.add(g); rig.tentacles.push(g);
    }
    return K.finalize(rig, "Large");
  };

  // 217: Lemure — melting fleshy lump of tormented infernal ooze with agonized face & grasping stub arms
  M["Lemure"] = (K) => {
    const rig = K.createRig("Lemure");
    const flesh = K.mat(0x9c6e58, { rough: 0.38 });
    const melt = K.mat(0x7c4c3c, { rough: 0.35 });
    const eyeM = K.mat(0xff4422, { emissive: 0xcc2200, emissiveIntensity: 0.7 });
    K.add(rig.body, K.G.sphere(0.68, 11, 8), flesh, [0, 0.45, 0], null, [1.22, 0.68, 1.18]);
    K.add(rig.body, K.G.sphere(0.45, 10, 8), melt, [0, 0.88, 0.05], null, [0.95, 0.92, 0.92]);
    const head = K.grp('head'); head.position.set(0, 1.05, 0.32);
    K.add(head, K.G.sphere(0.06, 6, 5), eyeM, [-0.14, 0.08, 0.14]);
    K.add(head, K.G.sphere(0.06, 6, 5), eyeM, [0.14, 0.08, 0.14]);
    rig.body.add(head); rig.head = head;
    const aL = K.makeLimb(0.55, 0.12, 0.08, flesh, { end: 'claw', restRot: [-0.55, 0, 0], name: 'leftArm' });
    const aR = K.makeLimb(0.55, 0.12, 0.08, flesh, { end: 'claw', restRot: [-0.55, 0, 0], name: 'rightArm' });
    aL.position.set(-0.46, 0.85, 0.18); aR.position.set(0.46, 0.85, 0.18);
    rig.body.add(aL, aR); rig.leftArm = aL; rig.rightArm = aR;
    return K.finalize(rig, "Medium");
  };

  // 218: Swarm of Lemures — bubbling sea of melted damned infernal faces & reaching hands
  M["Swarm of Lemures"] = (K) => {
    const rig = K.createRig("Swarm of Lemures");
    const flesh = K.mat(0x94624c, { rough: 0.35 });
    const eyeM = K.mat(0xff5522, { emissive: 0xdd2200, emissiveIntensity: 0.85 });
    K.add(rig.body, K.G.sphere(1.15, 12, 8), flesh, [0, 0.32, 0], null, [1.25, 0.36, 1.25]);
    for (let i = 0; i < 6; i++) {
      const ang = (i / 6) * Math.PI * 2;
      const g = K.grp('lem_' + i);
      g.position.set(Math.cos(ang) * 0.65, 0.55 + (i % 2) * 0.22, Math.sin(ang) * 0.65);
      K.add(g, K.G.sphere(0.24, 8, 6), flesh, [0, 0, 0]);
      K.add(g, K.G.sphere(0.04, 5, 4), eyeM, [-0.07, 0.05, 0.20]);
      K.add(g, K.G.sphere(0.04, 5, 4), eyeM, [0.07, 0.05, 0.20]);
      rig.body.add(g); rig.tentacles.push(g);
    }
    return K.finalize(rig, "Large");
  };

  // 219: Lich — ICONIC undead arch-sorcerer in gilded royal burial robes, horned iron crown, phylactery & crackling green soulfire
  M["Lich"] = (K) => K.buildHumanoid({
    name: "Lich", size: "Medium", skull: true, crown: true, skinColor: 0xd4cab0,
    armorColor: 0x261634, clothColor: 0x3c184e, accentColor: 0xe2b642, eyeColor: 0x55ff77,
    lowerBody: "robe", cape: true, collar: true, pauldrons: true,
    rightWeapon: "staff", weaponColor: 0x55ff77, weaponGlow: 0x22dd44,
    leftWeapon: "orb", leftWeaponColor: 0x88ff66, leftWeaponGlow: 0x33dd44,
    floating: true, flyHeight: 0.32, width: 1.0, heightMul: 1.14
  });

  // 220: Lizardfolk Geomancer — crested swamp lizard-shaman with bone fetishes & stone-tipped earth staff
  M["Lizardfolk Geomancer"] = (K) => K.buildHumanoid({
    name: "Lizardfolk Geomancer", size: "Medium", headType: "beast", hornStyle: "finCrest", snoutLen: 0.78,
    skinColor: 0x4c7442, armorColor: 0x5c462c, clothColor: 0x3c5228, accentColor: 0x98d848, eyeColor: 0xffcc22,
    footEnd: "claw", digitigrade: true, bareArms: true,
    rightWeapon: "staff", weaponColor: 0x88ee44, weaponGlow: 0x55aa22, tail: true, tailSpines: true, width: 1.02, heightMul: 1.02
  });

  // 221: Lizardfolk Sovereign — massive crowned crocodilian lizard-king with horned frill, war-trident & heavy spiked tail
  M["Lizardfolk Sovereign"] = (K) => K.buildHumanoid({
    name: "Lizardfolk Sovereign", size: "Medium", headType: "beast", hornStyle: "bronzeFrill", hornLen: 0.85, snoutLen: 0.88,
    skinColor: 0x365c34, armorColor: 0x8c682c, armorMetal: 0.65, clothColor: 0x621c18, accentColor: 0xe6b83c,
    eyeColor: 0xff8818, footEnd: "claw", digitigrade: true, pauldrons: true, cape: true,
    rightWeapon: "trident", weaponColor: 0xd8a840, leftWeapon: "shield", leftWeaponColor: 0x5c4022,
    tail: true, tailSpines: true, tailTip: "spikes", width: 1.22, heightMul: 1.14
  });

})(window);
