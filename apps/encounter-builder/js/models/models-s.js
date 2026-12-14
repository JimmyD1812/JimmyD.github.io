/* ============================================================================
   Procedural 3D Monster Models: S (50 Monsters, #307–#356)
   Every monster has its own individually specified silhouette & anatomy.
   ============================================================================ */
(function (global) {
  'use strict';
  const M = global.MONSTER_MODELS = global.MONSTER_MODELS || {};

  // 307: Sahuagin Warrior — lean shark-finned sea devil with webbed claws, sharp finned tail & ocean trident
  M["Sahuagin Warrior"] = (K) => K.buildHumanoid({
    name: "Sahuagin Warrior", size: "Medium", headType: "beast", hornStyle: "finCrest", snoutLen: 0.56,
    skinColor: 0x3a6e5c, armorColor: 0x2a4e44, clothColor: 0x1e3834, accentColor: 0x8cc8a4, eyeColor: 0xffcc22,
    bareArms: true, armEnd: "claw", footEnd: "claw", rightWeapon: "trident", tail: true, tailTip: "fin", width: 1.0, heightMul: 1.02
  });

  // 308: Sahuagin Priest — shark-cultist priestess in barnacle vestments wielding spectral shark-jaw staff
  M["Sahuagin Priest"] = (K) => K.buildHumanoid({
    name: "Sahuagin Priest", size: "Medium", headType: "beast", hornStyle: "bronzeFrill", snoutLen: 0.55,
    skinColor: 0x326458, armorColor: 0x263c48, clothColor: 0x4c1824, accentColor: 0x66ffbb, eyeColor: 0x66ff99,
    lowerBody: "robe", rightWeapon: "staff", weaponColor: 0x66ffbb, weaponGlow: 0x22cc88, tail: true, tailTip: "fin", width: 0.98, heightMul: 1.04
  });

  // 309: Sahuagin Baron — ICONIC FOUR-ARMED giant shark-devil warlord with crown-fin, gilded trident & coral shield!
  M["Sahuagin Baron"] = (K) => K.buildHumanoid({
    name: "Sahuagin Baron", size: "Large", headType: "beast", hornStyle: "finCrest", hornLen: 0.95, snoutLen: 0.68,
    skinColor: 0x2a5c4e, armorColor: 0x6c5228, armorMetal: 0.65, clothColor: 0x5c181c, accentColor: 0xe6b842, eyeColor: 0xffaa18,
    bareArms: true, armEnd: "claw", extraArmPairs: 1, extraArmEnd: "claw", pauldrons: true,
    rightWeapon: "trident", weaponColor: 0xe6c048, leftWeapon: "shield", leftWeaponColor: 0x3a5248,
    tail: true, tailSpines: true, tailTip: "fin", width: 1.30, heightMul: 1.16
  });

  // 310: Salamander Fire Snake — slithering molten-orange elemental flame-viper with blazing spine ridges!
  M["Salamander Fire Snake"] = (K) => {
    const rig = K.createRig("Salamander Fire Snake");
    const scale = K.mat(0xd84814, { emissive: 0xaa2404, emissiveIntensity: 0.75, rough: 0.4 });
    const flame = K.mat(0xffaa18, { emissive: 0xff7700, emissiveIntensity: 1.1 });
    const eyeM = K.mat(0xffee66, { emissive: 0xffdd22, emissiveIntensity: 1.2 });
    const chain = K.makeChain(8, 0.24, 0.04, 0.30, scale, { dir: [0, -0.06, -1], curveY: 0.28, spines: true, spineMat: flame, tip: 'flame', name: 'tail' });
    chain.position.set(0, 0.42, 0.45); rig.body.add(chain); rig.tail = chain;
    const { head, jaw } = K.makeJawedHead({ scale: 0.62, skinMat: scale, accentMat: flame, eyeMat: eyeM, hornStyle: 'finCrest', snoutLen: 0.72 });
    head.position.set(0, 0.56, 0.68); rig.body.add(head); rig.head = head; rig.jaw = jaw;
    return K.finalize(rig, "Medium");
  };

  // 311: Salamander — fiery serpentine elemental humanoid with long lava-snake tail, blazing crest & red-hot flame spear
  M["Salamander"] = (K) => K.buildHumanoid({
    name: "Salamander", size: "Large", lowerBody: "serpent", serpentMat: K.mat(0xc83e12, { emissive: 0x881c04, emissiveIntensity: 0.65 }),
    headType: "beast", hornStyle: "finCrest", snoutLen: 0.62,
    skinColor: 0xd44614, skinEmissive: 0x881c04, armorColor: 0x3a2018, armorMetal: 0.6, clothColor: 0xff6614,
    accentColor: 0xffaa22, eyeColor: 0xffee55, bareArms: true,
    rightWeapon: "spear", weaponColor: 0xff7718, weaponGlow: 0xff4400, tailSpines: true, width: 1.14, heightMul: 1.12
  });

  // 312: Salamander Inferno Master — towering obsidian-armored flame-lord salamander with blazing crown & twin-pronged fire trident
  M["Salamander Inferno Master"] = (K) => K.buildHumanoid({
    name: "Salamander Inferno Master", size: "Large", lowerBody: "serpent", serpentMat: K.mat(0x8c1e0c, { emissive: 0xaa2804, emissiveIntensity: 0.8 }),
    headType: "beast", hornStyle: "swept", hornLen: 1.15, snoutLen: 0.68,
    skinColor: 0xb82c10, skinEmissive: 0xaa2404, armorColor: 0x261c20, armorMetal: 0.85, clothColor: 0xff5510,
    accentColor: 0xffcc28, eyeColor: 0xffff66, pauldrons: true, spikedPauldrons: true,
    rightWeapon: "trident", weaponColor: 0xff9922, weaponGlow: 0xff4400, weaponScale: 1.25,
    leftWeapon: "orb", leftWeaponColor: 0xff6614, leftWeaponGlow: 0xff3300, tailSpines: true, width: 1.26, heightMul: 1.20
  });

  // 313: Satyr — sprightly goat-legged woodland fey with curling ram horns, goatee & pan-flute/dagger
  M["Satyr"] = (K) => K.buildHumanoid({
    name: "Satyr", size: "Medium", skinColor: 0xc89a78, armorColor: 0x5c422c, clothColor: 0x3a6432,
    accentColor: 0xd8b048, eyeColor: 0xffcc33, hairColor: 0x5c361e, beardColor: 0x5c361e,
    horns: true, hornScale: 0.85, hornColor: 0xc2b090, footEnd: "hoof", digitigrade: true, bareArms: true,
    rightWeapon: "lute", width: 0.92, heightMul: 0.96
  });

  // 314: Satyr Revelmaster — exuberant garlanded fey lord with grand sweeping horns, festive scarlet cloak & glowing revel-staff
  M["Satyr Revelmaster"] = (K) => K.buildHumanoid({
    name: "Satyr Revelmaster", size: "Medium", helm: "crown", helmColor: 0x58a838, skinColor: 0xc29270,
    armorColor: 0x7c1c36, clothColor: 0x32622e, accentColor: 0xf4cc48, eyeColor: 0xffdd44,
    horns: true, hornScale: 1.25, hornColor: 0xd8c8a8, beardColor: 0x4c2c18, footEnd: "hoof", digitigrade: true,
    cape: true, rightWeapon: "staff", weaponColor: 0xff88ee, weaponGlow: 0xdd44cc, leftWeapon: "lute", width: 1.0, heightMul: 1.04
  });

  // 315: Scarecrow — ICONIC burlap-sacked straw construct with stitched jack-o'-lantern pumpkin/sack head, wide straw hat & clawing rake-hands!
  M["Scarecrow"] = (K) => K.buildHumanoid({
    name: "Scarecrow", size: "Medium", helm: "wizardHat", helmColor: 0x4c3a24,
    skinColor: 0xb89660, skinRough: 0.95, armorColor: 0x624e36, armorRough: 0.95, armorMetal: 0,
    clothColor: 0x4a3826, accentColor: 0xff8818, eyeColor: 0xffaa18, armEnd: "claw", armLenMul: 1.18,
    hunch: 0.12, width: 0.88, heightMul: 1.06,
    extraFn: (rig, torso) => {
      // Wooden cross-pole sticking out behind shoulders + tufts of yellow straw
      const pole = K.mat(0x52381e, { rough: 0.92 });
      const straw = K.mat(0xdcb858, { rough: 0.9 });
      K.add(torso, K.G.cyl(0.04, 0.04, 1.35, 6), pole, [0, 0.58, -0.22], [0, 0, Math.PI / 2]);
      K.add(torso, K.G.cone(0.14, 0.36, 5), straw, [-0.46, 0.62, 0], [0, 0, 1.2]);
      K.add(torso, K.G.cone(0.14, 0.36, 5), straw, [0.46, 0.62, 0], [0, 0, -1.2]);
    }
  });

  // 316: Scout — hooded forest-green ranger in leather tunic armed with longbow & shortsword
  M["Scout"] = (K) => K.buildHumanoid({
    name: "Scout", size: "Medium", helm: "hood", helmColor: 0x2e4e2a, skinColor: 0xc8a080,
    armorColor: 0x4e3c28, clothColor: 0x2c4a28, accentColor: 0x9c8456, eyeColor: 0x2c241c,
    cape: true, rightWeapon: "bow", leftWeapon: "sword", width: 0.92, heightMul: 0.98
  });

  // 317: Scout Captain — seasoned hooded ranger commander with wolf-fur pauldron, twin-curved bow & gleaming shortsword
  M["Scout Captain"] = (K) => K.buildHumanoid({
    name: "Scout Captain", size: "Medium", helm: "hood", helmColor: 0x1e3c24, skinColor: 0xc29878,
    armorColor: 0x3e3224, clothColor: 0x24462a, accentColor: 0xd8b048, eyeColor: 0x66cc88,
    cape: true, pauldrons: true, rightWeapon: "sword", leftWeapon: "bow", width: 1.0, heightMul: 1.04
  });

  // 318: Sea Hag — grotesque bloated kelp-draped drowned witch with barnacle-covered hunch & dripping claws
  M["Sea Hag"] = (K) => K.buildHumanoid({
    name: "Sea Hag", size: "Medium", skinColor: 0x5c847c, skinRough: 0.38, armorColor: 0x2c4e46,
    clothColor: 0x24423a, accentColor: 0x88ccaa, eyeColor: 0xffee22, hairColor: 0x1c3c2c,
    lowerBody: "robe", hunch: 0.34, bareArms: true, armEnd: "claw", armLenMul: 1.15, width: 0.96, heightMul: 0.96
  });

  // 319: Shadow — eerie pitch-black wispy silhouette figure with stretched clawed arms & haunting cold eyes
  M["Shadow"] = (K) => K.buildHumanoid({
    name: "Shadow", size: "Medium", ghostly: true, lowerBody: "ghostTail", flyHeight: 0.38,
    skinColor: 0x0e0c14, skinEmissive: 0x120a20, armorColor: 0x0a0810, clothColor: 0x161224, accentColor: 0x5544aa,
    eyeColor: 0xaa88ff, bareArms: true, armLenMul: 1.25, armEnd: "claw", width: 0.86, heightMul: 1.06,
    leftArmPose: [-0.95], rightArmPose: [-0.95]
  });

  // 320: Shadow Demon — winged pitch-black abyssal nightmare fiend with curved horns, glowing violet claws & smoky legs
  M["Shadow Demon"] = (K) => K.buildHumanoid({
    name: "Shadow Demon", size: "Medium", ghostly: true, lowerBody: "ghostTail", flyHeight: 0.55,
    skinColor: 0x161220, skinEmissive: 0x261040, armorColor: 0x100c18, clothColor: 0x1c1428, accentColor: 0xaa44ff,
    eyeColor: 0xee44ff, horns: true, hornScale: 1.25, hornColor: 0x0c0810, bareArms: true, armEnd: "claw",
    wings: "energy", wingSpan: 2.35, wingColor: 0x241438, wingGlow: 0x6622aa, width: 1.04, heightMul: 1.06
  });

  // 321-322: SHADOW DRAGONS (Semi-translucent smoky obsidian scales, glowing violet shadowfire eyes, tattered shadow wings!)
  M["Juvenile Shadow Dragon"] = (K) => K.buildDragon({
    name: "Juvenile Shadow Dragon", size: "Medium", age: "young",
    color: 0x181422, bellyColor: 0x2e2440, accentColor: 0x8844cc, hornColor: 0x0e0a14, wingColor: 0x221832, eyeColor: 0xcc66ff,
    emissive: 0x281044, emissiveIntensity: 0.45, translucentWings: true, hornStyle: "swept", hornLen: 0.92, spineCount: 6
  });
  M["Shadow Dragon"] = (K) => K.buildDragon({
    name: "Shadow Dragon", size: "Huge", age: "adult",
    color: 0x120e1c, bellyColor: 0x241c38, accentColor: 0xaa44ee, hornColor: 0x0a0610, wingColor: 0x1c122c, eyeColor: 0xee66ff,
    emissive: 0x361458, emissiveIntensity: 0.55, wingStyle: "energy", translucentWings: true, hornStyle: "swept",
    hornLen: 1.32, doubleHorns: true, chinSpikes: true, spineCount: 9, tailTip: "flame"
  });

  // 323: Shambling Mound — REBUILT hulking layered bog-vegetation horror: cascading moss/fern frond tiers, gnarled creeping roots, shadowed glowing eyes inside the foliage mass & heavy vine-wrapped pseudopod arms!
  M["Shambling Mound"] = (K) => {
    const rig = K.createRig("Shambling Mound");
    const bog = K.mat(0x283e1c, { rough: 0.94, tex: 'wood', bumpScale: 0.032 });
    const moss = K.mat(0x3e6226, { rough: 0.90, tex: 'feathers', bumpScale: 0.026 });
    const rot = K.mat(0x3a2e1c, { rough: 0.95, tex: 'wood', bumpScale: 0.030 });
    const vine = K.mat(0x527a30, { rough: 0.86, tex: 'wood', bumpScale: 0.024 });
    const hollow = K.mat(0x0c1208, { rough: 0.96, tex: 'none' });
    const spark = K.mat(0x88eeff, { emissive: 0x44bbff, emissiveIntensity: 1.25, tex: 'none' });

    // Chaotic asymmetric bog-mass core built from irregular organic moss mounds (NO uniform beehive cone!)
    K.add(rig.body, K.G.craggyRock(0.86), bog, [0, 0.88, -0.06], [0.15, 0.4, 0.1], [1.26, 1.08, 1.10]);
    K.add(rig.body, K.G.craggyRock(0.70), rot, [-0.34, 1.48, -0.14], [0.22, -0.5, 0.18], [1.18, 0.88, 1.04]);
    K.add(rig.body, K.G.craggyRock(0.66), bog, [0.38, 1.54, -0.10], [-0.14, 0.7, -0.15], [1.14, 0.92, 0.98]);
    K.add(rig.body, K.G.craggyRock(0.58), moss, [0.06, 1.94, -0.18], [0.18, 0.2, 0], [1.22, 0.72, 1.02]);

    // Irregular overhanging layered moss/fern vegetation curtains draped asymmetrically down shoulders, chest & hips!
    const frondClusters = [
      // [x, y, z, rx, ry, rz, sx, sy, mat]
      [-0.64, 1.82, 0.24, -0.28, -0.62, Math.PI + 0.18, 1.08, 0.92, moss],
      [0.62, 1.88, 0.22, -0.24, 0.58, Math.PI - 0.15, 1.04, 0.96, moss],
      [-0.22, 1.98, 0.34, -0.32, -0.18, Math.PI + 0.08, 0.92, 0.78, bog],
      [0.28, 1.94, 0.32, -0.30, 0.24, Math.PI - 0.10, 0.96, 0.82, moss],
      [-0.56, 1.24, 0.58, -0.18, -0.52, Math.PI + 0.14, 1.12, 0.94, bog],
      [0.12, 1.16, 0.68, -0.22, 0.12, Math.PI - 0.06, 1.06, 0.98, moss],
      [0.64, 1.28, 0.52, -0.16, 0.64, Math.PI - 0.18, 1.08, 0.88, rot],
      [-0.74, 0.78, 0.42, -0.12, -0.82, Math.PI + 0.12, 1.16, 0.92, moss],
      [0.72, 0.74, 0.44, -0.14, 0.78, Math.PI - 0.12, 1.14, 0.88, bog],
      [-0.28, 0.66, 0.78, -0.20, -0.24, Math.PI + 0.06, 1.10, 0.82, rot],
      [0.34, 0.62, 0.74, -0.18, 0.32, Math.PI - 0.08, 1.06, 0.80, moss],
      [0.0, 1.72, -0.68, 0.28, Math.PI, Math.PI, 1.24, 1.08, bog],
      [-0.58, 1.18, -0.64, 0.22, -2.35, Math.PI, 1.18, 1.02, moss],
      [0.58, 1.14, -0.62, 0.24, 2.38, Math.PI, 1.16, 0.98, rot]
    ];
    frondClusters.forEach(([x, y, z, rx, ry, rz, sx, sy, m]) => {
      K.add(rig.body, K.G.featherPlume(), m, [x, y, z], [rx, ry, rz], [sx, sy, 0.68]);
    });

    // Tangled gnarled swamp roots & overhanging creeping vines draping asymmetrically across shoulders & chest!
    const vinePaths = [
      [[-0.86, 0.08, 0.48], [-0.94, 0.88, 0.46], [-0.46, 1.66, 0.48], [0.22, 2.02, 0.12]],
      [[0.88, 0.06, 0.40], [0.92, 0.96, 0.38], [0.42, 1.78, 0.38], [-0.30, 2.04, 0.04]],
      [[-0.38, 1.92, 0.38], [-0.46, 1.18, 0.68], [-0.32, 0.42, 0.76]],
      [[0.44, 1.88, 0.36], [0.54, 1.14, 0.64], [0.40, 0.36, 0.72]],
      [[-0.72, 0.12, -0.68], [-0.88, 1.02, -0.48], [-0.36, 1.84, -0.22]],
      [[0.74, 0.10, -0.64], [0.84, 1.08, -0.44], [0.32, 1.82, -0.26]]
    ];
    vinePaths.forEach((pts, idx) => {
      K.add(rig.body, K.taperTube(pts, 0.11, 0.036, 5, 8), idx % 2 === 0 ? rot : vine);
    });

    // Deep shadowed foliage cavity in upper mass with eerie glowing swamp-lightning eyes peering out!
    const head = K.grp('head'); head.position.set(0, 1.56, 0.54);
    K.add(head, K.G.sphere(0.32, 8, 6), hollow, [0, 0, -0.06], null, [1.28, 0.68, 0.75]);
    K.addBrowRidge(head, { scale: 1.05, mat: moss, xInner: 0.04, xMid: 0.20, xOut: 0.34, yInner: 0.14, yPeak: 0.22, yBack: 0.16, zFront: 0.22, zMid: 0.14, zBack: -0.08, rStart: 0.072, rEnd: 0.036 });
    for (const sx of [-1, 1]) {
      K.addDetailedEye(head, 0.082, spark, [sx * 0.18, 0.03, 0.12], { predator: true, side: sx, noPupil: true, hoodMat: bog });
    }
    rig.body.add(head); rig.head = head;

    // Two massive heavy vine-wrapped pseudopod arms (rig.leftArm / rig.rightArm!) + 2 whipping root tendrils
    const buildBogArm = (side, name) => {
      const a = K.grp(name);
      const pose = K.grp('arm_pose'); a.add(pose);
      K.add(pose, K.taperTube([[0, 0, 0], [side * 0.34, -0.48, 0.24], [side * 0.44, -1.04, 0.56], [side * 0.36, -1.36, 0.72]], 0.26, 0.12, 6, 8), bog);
      K.add(pose, K.taperTube([[side * 0.08, 0.08, 0.12], [side * 0.42, -0.52, 0.38], [side * 0.48, -1.16, 0.66]], 0.075, 0.032, 5, 7), vine);
      K.add(pose, K.G.featherPlume(), moss, [side * 0.18, -0.18, 0.18], [-0.2, side * 0.6, Math.PI], [0.72, 0.62, 0.55]);
      for (let f = -1; f <= 1; f++) {
        K.add(pose, K.taperTube([[side * 0.36, -1.28, 0.68], [side * 0.36 + f * 0.14, -1.56, 0.84], [side * 0.36 + f * 0.18, -1.72, 0.94]], 0.055, 0.016, 4, 5), rot);
      }
      return a;
    };
    const aL = buildBogArm(-1, 'leftArm'); aL.position.set(-0.78, 1.48, 0.12);
    const aR = buildBogArm(1, 'rightArm');  aR.position.set(0.78, 1.48, 0.12);
    rig.body.add(aL, aR); rig.leftArm = aL; rig.rightArm = aR;

    for (const sx of [-1, 1]) {
      const tendril = K.makeCurvedTentacle([[0, 0, 0], [sx * 0.42, -0.12, 0.38], [sx * 0.76, -0.36, 0.68], [sx * 0.96, -0.18, 0.92]], 0.11, 0.025, vine, { name: 'smTendril_' + sx });
      tendril.position.set(sx * 0.68, 0.92, 0.34);
      rig.body.add(tendril); rig.tentacles.push(tendril);
    }
    return K.finalize(rig, "Large");
  };

  // 324: Shield Guardian — broad-shouldered arcane bronze-and-wood sentinel golem with glowing spell-crystal embedded in chest!
  M["Shield Guardian"] = (K) => K.buildHumanoid({
    name: "Shield Guardian", size: "Large", helm: "knight", helmColor: 0x8e7244, helmMetal: 0.72,
    skinColor: 0x624e34, armorColor: 0x7e643c, armorMetal: 0.65, clothColor: 0x423220, accentColor: 0x55ddff,
    eyeColor: 0x55e8ff, pauldrons: true, width: 1.50, heightMul: 1.12,
    extraFn: (rig, torso) => {
      const gem = K.mat(0x55e8ff, { emissive: 0x22bbff, emissiveIntensity: 1.2 });
      K.add(torso, K.G.oct(0.22, 0), gem, [0, 0.45, 0.35]);
      K.add(torso, K.G.torus(0.28, 0.04, 6, 14), K.mat(0xd8a840, { metal: 0.85 }), [0, 0.45, 0.34]);
    }
  });

  // 325-328: SILVER DRAGONS (Gleaming mirror-silver scales, iconic tall fluted noble crest, icy-blue shimmering wings!)
  M["Silver Dragon Wyrmling"] = (K) => K.buildDragon({
    name: "Silver Dragon Wyrmling", size: "Medium", age: "wyrmling", metallic: true,
    color: 0xc8d2de, bellyColor: 0xedf2f8, accentColor: 0x88ccff, hornColor: 0x7e8a9a, wingColor: 0xb8c8da, eyeColor: 0x88eeff,
    hornStyle: "silverCrest", hornLen: 0.75, spineCount: 5
  });
  M["Young Silver Dragon"] = (K) => K.buildDragon({
    name: "Young Silver Dragon", size: "Large", age: "young", metallic: true,
    color: 0xc0cad8, bellyColor: 0xe8eef6, accentColor: 0x77c4ff, hornColor: 0x727e90, wingColor: 0xb0c2d4, eyeColor: 0x77e8ff,
    hornStyle: "silverCrest", hornLen: 0.96, spineCount: 6, neckMul: 1.14
  });
  M["Adult Silver Dragon"] = (K) => K.buildDragon({
    name: "Adult Silver Dragon", size: "Huge", age: "adult", metallic: true,
    color: 0xb8c4d2, bellyColor: 0xe4eaf4, accentColor: 0x66bcff, hornColor: 0x687486, wingColor: 0xa6bad0, eyeColor: 0x66e4ff,
    hornStyle: "silverCrest", hornLen: 1.20, spineCount: 8, neckMul: 1.20, chinSpikes: true
  });
  M["Ancient Silver Dragon"] = (K) => K.buildDragon({
    name: "Ancient Silver Dragon", size: "Gargantuan", age: "ancient", metallic: true,
    color: 0xd0dae6, bellyColor: 0xf4f8fc, accentColor: 0x99ddff, hornColor: 0x7e8c9e, wingColor: 0xc0d2e6, eyeColor: 0xaaeeff,
    hornStyle: "silverCrest", hornLen: 1.46, spineCount: 10, neckMul: 1.28, chinSpikes: true, tailTip: "fin"
  });

  // 329: Skeleton — classic rattling ivory-bone undead warrior with ribcage, skull, shortsword & rusted shield
  M["Skeleton"] = (K) => K.buildHumanoid({
    name: "Skeleton", size: "Medium", skull: true, skeletal: true, skinColor: 0xdcd2bc,
    armorColor: 0xc8bea6, clothColor: 0x48382c, accentColor: 0x8a8e94, eyeColor: 0xffaa22,
    rightWeapon: "sword", leftWeapon: "shield", leftWeaponColor: 0x62503e, width: 0.86, heightMul: 1.0
  });

  // 330: Warhorse Skeleton — articulated skeletal undead charger with exposed rib-barrel, equine skull & glowing sockets!
  M["Warhorse Skeleton"] = (K) => {
    const rig = K.createRig("Warhorse Skeleton");
    const bone = K.mat(0xd8ceb4, { rough: 0.62 });
    const eyeM = K.mat(0xffaa22, { emissive: 0xff7700, emissiveIntensity: 0.95 });
    K.add(rig.body, K.G.cyl(0.09, 0.09, 1.55, 6), bone, [0, 1.22, 0], [Math.PI / 2, 0, 0]);
    for (let i = 0; i < 6; i++) {
      K.add(rig.body, K.G.torus(0.32, 0.04, 5, 12), bone, [0, 1.06, 0.45 - i * 0.18], [0, 0, 0], [0.85, 1.05, 1]);
    }
    const coords = [[-0.26, 0.56], [0.26, 0.56], [-0.26, -0.58], [0.26, -0.58]];
    coords.forEach(([lx, lz], i) => {
      const lg = K.makeLimb(1.05, 0.075, 0.055, bone, { end: 'hoof', name: 'wsLeg_' + i });
      lg.position.set(lx, 1.05, lz); rig.body.add(lg);
      if (i === 0) rig.leftArm = lg; else if (i === 1) rig.rightArm = lg;
      else if (i === 2) rig.leftLeg = lg; else rig.rightLeg = lg;
    });
    const neck = K.grp('neck'); neck.position.set(0, 1.28, 0.68);
    K.add(neck, K.G.cyl(0.08, 0.10, 0.68, 6), bone, [0, 0.30, 0.16], [0.5, 0, 0]);
    const { head, jaw } = K.makeJawedHead({ scale: 0.68, skinMat: bone, accentMat: bone, eyeMat: eyeM, snoutLen: 0.95, hornStyle: 'none' });
    head.position.set(0, 0.62, 0.36); neck.add(head); rig.body.add(neck); rig.neck = neck; rig.head = head; rig.jaw = jaw;
    const tail = K.makeChain(4, 0.05, 0.02, 0.22, bone, { dir: [0, -0.45, -0.85], name: 'tail' });
    tail.position.set(0, 1.22, -0.78); rig.body.add(tail); rig.tail = tail;
    return K.finalize(rig, "Large");
  };

  // 331: Minotaur Skeleton — hulking bleached-bone bull-horned undead minotaur with exposed ribs & massive rusted greataxe
  M["Minotaur Skeleton"] = (K) => K.buildHumanoid({
    name: "Minotaur Skeleton", size: "Large", skeletal: true, headType: "beast", hornStyle: "bull", hornLen: 1.2, hornColor: 0xe6dcc4,
    skinColor: 0xd6ccb4, armorColor: 0xc2b89e, clothColor: 0x3c2c24, accentColor: 0x8e867c, eyeColor: 0xff4422,
    footEnd: "hoof", digitigrade: true, rightWeapon: "greataxe", weaponColor: 0x7c746c, width: 1.24, heightMul: 1.16
  });

  // 332: Flaming Skeleton — charred blackened-bone undead engulfed in blazing orange fire-aura & burning claws!
  M["Flaming Skeleton"] = (K) => K.buildHumanoid({
    name: "Flaming Skeleton", size: "Medium", skull: true, skeletal: true, headFlame: 0xff6614,
    skinColor: 0x382824, skinEmissive: 0xcc3308, armorColor: 0x2c1c18, clothColor: 0xff5510,
    accentColor: 0xffaa22, eyeColor: 0xffee44, armEnd: "claw", width: 0.92, heightMul: 1.04
  });

  // 333-338: ALL SIX SLAADI (Frog-like Limbo chaos beasts — each color has distinct build, tusks, weapon & features!)
  M["Slaad Tadpole"] = (K) => {
    const rig = K.createRig("Slaad Tadpole");
    const skin = K.mat(0x5c7498, { rough: 0.42 });
    const eyeM = K.mat(0xffcc22, { emissive: 0xff9900, emissiveIntensity: 0.85 });
    const { head, jaw } = K.makeJawedHead({ scale: 0.85, skinMat: skin, accentMat: skin, eyeMat: eyeM, snoutLen: 0.48, hornStyle: 'none' });
    head.position.set(0, 0.36, 0.25); rig.body.add(head); rig.head = head; rig.jaw = jaw;
    const tail = K.makeChain(5, 0.26, 0.04, 0.28, skin, { dir: [0, -0.05, -1], tip: 'fin', name: 'tail' });
    tail.position.set(0, 0.34, -0.05); rig.body.add(tail); rig.tail = tail;
    return K.finalize(rig, "Tiny");
  };
  M["Red Slaad"] = (K) => K.buildHumanoid({
    name: "Red Slaad", size: "Large", headType: "beast", hornStyle: "none", snoutLen: 0.48,
    skinColor: 0xb43228, armorColor: 0x9c2820, clothColor: 0x621814, accentColor: 0xe6d4b0, eyeColor: 0xffee22,
    bellyBulge: true, hunch: 0.22, bareArms: true, armEnd: "claw", footEnd: "claw", width: 1.44, heightMul: 1.08
  });
  M["Blue Slaad"] = (K) => K.buildHumanoid({
    name: "Blue Slaad", size: "Large", headType: "beast", hornStyle: "finCrest", snoutLen: 0.50,
    skinColor: 0x2c5c9c, armorColor: 0x224a84, clothColor: 0x1a3662, accentColor: 0xd8e0ea, eyeColor: 0xffaa22,
    bellyBulge: true, hunch: 0.20, bareArms: true, armEnd: "hook", footEnd: "claw", width: 1.48, heightMul: 1.12
  });
  M["Green Slaad"] = (K) => K.buildHumanoid({
    name: "Green Slaad", size: "Large", headType: "beast", hornStyle: "bronzeFrill", snoutLen: 0.52,
    skinColor: 0x367c44, armorColor: 0x286234, clothColor: 0x422a5c, accentColor: 0x99ff55, eyeColor: 0xffee33,
    bareArms: true, armEnd: "claw", footEnd: "claw", rightWeapon: "staff", weaponColor: 0xcc66ff, weaponGlow: 0x9922ff,
    width: 1.24, heightMul: 1.10
  });
  M["Gray Slaad"] = (K) => K.buildHumanoid({
    name: "Gray Slaad", size: "Medium", headType: "beast", hornStyle: "swept", hornLen: 0.65, snoutLen: 0.50,
    skinColor: 0x7c828c, armorColor: 0x4c525c, clothColor: 0x363a44, accentColor: 0x88ccff, eyeColor: 0x66e8ff,
    cape: true, bareArms: true, armEnd: "claw", rightWeapon: "greatsword", weaponColor: 0x99ddff, weaponGlow: 0x44aaff,
    width: 1.08, heightMul: 1.06
  });
  M["Death Slaad"] = (K) => K.buildHumanoid({
    name: "Death Slaad", size: "Medium", headType: "beast", hornStyle: "swept", hornLen: 0.85, hornColor: 0x221c28, snoutLen: 0.52,
    skinColor: 0x222028, skinEmissive: 0x280c36, armorColor: 0x181620, clothColor: 0x4a1228, accentColor: 0xdd44ff,
    eyeColor: 0xff3344, cape: true, collar: true, bareArms: true, armEnd: "claw",
    rightWeapon: "greatsword", weaponColor: 0xcc44ff, weaponGlow: 0x9911dd, width: 1.14, heightMul: 1.12
  });

  // 339: Solar — supreme radiant gold-and-ivory archangel with colossal sweeping wings, blazing longbow & dancing greatsword!
  M["Solar"] = (K) => K.buildHumanoid({
    name: "Solar", size: "Large", helm: "crown", helmColor: 0xffe466, skinColor: 0xd4c298, skinMetal: 0.35,
    armorColor: 0xf6eed8, armorMetal: 0.65, clothColor: 0xffffff, accentColor: 0xffd848, eyeColor: 0xffffff,
    halo: true, cape: true, pauldrons: true,
    wings: "feathered", wingSpan: 3.25, wingColor: 0xffffff, wingBoneColor: 0xffd858,
    rightWeapon: "greatsword", weaponColor: 0xffee88, weaponGlow: 0xffcc22, weaponScale: 1.25,
    leftWeapon: "bow", leftWeaponColor: 0xffe066, leftWeaponGlow: 0xffaa18,
    floating: true, flyHeight: 0.68, width: 1.18, heightMul: 1.24
  });

  // 340: Spectator — sculpted hovering ochre-green beholder-kin with anchored socket & proud central slit eye + 4 curved eyestalks
  M["Spectator"] = (K) => {
    const rig = K.createRig("Spectator");
    const hide = K.mat(0x648042, { rough: 0.50, tex: 'hide' });
    const plate = K.mat(0x445a2c, { rough: 0.42, tex: 'chitin' });
    const sclera = K.mat(0xf5efe0, { rough: 0.12, tex: 'none' });
    const iris = K.mat(0x44ccff, { emissive: 0x2299ee, emissiveIntensity: 1.0, rough: 0.12, tex: 'none' });
    rig.floating = true; rig.flyHeight = 0.74;
    K.add(rig.body, K.sculptedSphere(0.70, 12, 9, 'craggy', 0.06), hide, [0, 0.80, 0]);
    // Anchored fleshy socket rim on rig.body so rotating eyeball never clips!
    K.add(rig.body, K.G.torus(0.30, 0.075, 6, 14), plate, [0, 0.84, 0.62]);
    const head = K.grp('head'); head.position.set(0, 0.84, 0.66);
    K.addDetailedEye(head, 0.27, iris, [0, 0, 0], { scleraMat: sclera, noSocket: true, slit: true });
    rig.body.add(head); rig.head = head;
    const jaw = K.grp('jaw'); jaw.position.set(0, 0.42, 0.45);
    K.add(jaw, K.G.torus(0.28, 0.07, 6, 12, Math.PI), plate, [0, -0.04, 0.10], [Math.PI / 2, 0, Math.PI]);
    rig.body.add(jaw); rig.jaw = jaw;
    const cols = [0xff44cc, 0x55ddff, 0xffaa22, 0x9955ff];
    for (let i = 0; i < 4; i++) {
      const ang = (i / 4) * Math.PI * 2 + Math.PI / 4;
      const ca = Math.cos(ang), sa = Math.sin(ang);
      const es = K.grp('specEye_' + i);
      es.position.set(ca * 0.44, 1.24, sa * 0.36);
      const pts = [[0, -0.04, 0], [ca * 0.25, 0.36, sa * 0.22], [ca * 0.55, 0.56, sa * 0.48 + 0.08]];
      K.add(es, K.taperTube(pts, 0.068, 0.036, 6, 7, { rings: 3, ringAmp: 0.08 }), hide);
      K.addDetailedEye(es, 0.088, K.mat(cols[i], { emissive: cols[i], emissiveIntensity: 1.0, tex: 'none' }), pts[2], { scleraMat: sclera, socketMat: plate, slit: true, lean: true });
      rig.body.add(es); rig.eyestalks.push(es);
    }
    return K.finalize(rig, "Medium");
  };

  // 341: Specter — jagged ragged teal-black torment wraith drifting silently with outstretched grasping hands
  M["Specter"] = (K) => K.buildHumanoid({
    name: "Specter", size: "Medium", ghostly: true, lowerBody: "ghostTail", flyHeight: 0.55,
    skinColor: 0x3c6468, skinEmissive: 0x1a484e, armorColor: 0x243c42, clothColor: 0x1a2e34, accentColor: 0x66ffee,
    eyeColor: 0x66ffee, helm: "hood", helmColor: 0x1e343a, armEnd: "claw",
    leftArmPose: [-1.15], rightArmPose: [-1.15], width: 0.90, heightMul: 1.04
  });

  // 342-345: ALL FOUR SPHINXES (Distinct sizes, royal headdresses, wing plumage & celestial crowns!)
  M["Sphinx of Wonder"] = (K) => K.buildQuadruped({
    name: "Sphinx of Wonder", size: "Tiny", headType: "humanoid", faceColor: 0xd8b288, helm: "crown",
    skinColor: 0xd4a456, accentColor: 0x55ccff, eyeColor: 0x66eeff,
    width: 0.85, length: 1.45, legLen: 0.72, footEnd: "paw",
    wings: "feathered", wingSpan: 2.15, wingColor: 0xf4e4c4, tailSegs: 4, tailUp: true
  });
  M["Sphinx of Secrets"] = (K) => K.buildQuadruped({
    name: "Sphinx of Secrets", size: "Large", headType: "humanoid", faceColor: 0xb88e6c, helm: "hood",
    skinColor: 0x6c4c78, accentColor: 0xcc66ff, eyeColor: 0xee77ff,
    width: 1.04, length: 1.75, legLen: 0.96, footEnd: "paw",
    wings: "feathered", wingSpan: 2.65, wingColor: 0x3a244c, tailSegs: 5, tailTip: "spade"
  });
  M["Sphinx of Lore"] = (K) => K.buildQuadruped({
    name: "Sphinx of Lore", size: "Large", headType: "humanoid", faceColor: 0xc8a078, helm: "crown",
    skinColor: 0xc29848, accentColor: 0x2a5496, eyeColor: 0x88ddff,
    width: 1.08, length: 1.82, legLen: 0.98, footEnd: "paw",
    wings: "feathered", wingSpan: 2.85, wingColor: 0xd8b862, tailSegs: 5, tailTip: "flame"
  });
  M["Sphinx of Valor"] = (K) => K.buildQuadruped({
    name: "Sphinx of Valor", size: "Large", headType: "humanoid", faceColor: 0xc49468, helm: "horned",
    skinColor: 0xb87e34, accentColor: 0xe6b83c, eyeColor: 0xffee55,
    width: 1.18, length: 1.92, legLen: 1.02, footEnd: "paw", armorPlates: true,
    wings: "feathered", wingSpan: 3.05, wingColor: 0xf2e4c0, tailSegs: 5, tailTip: "flame"
  });

  // 346: Spy — sleek cloaked urban operative in dark coat carrying shortsword & compact hand crossbow
  M["Spy"] = (K) => K.buildHumanoid({
    name: "Spy", size: "Medium", skinColor: 0xc8a286, armorColor: 0x2c303a, clothColor: 0x222630,
    accentColor: 0x9aa4b0, eyeColor: 0x26201c, hairColor: 0x342820, cape: true,
    rightWeapon: "sword", leftWeapon: "crossbow", width: 0.90, heightMul: 0.98
  });

  // 347: Spy Master — masked aristocratic spymaster in high-collared shadow-velvet cloak with poisoned rapier & crossbow
  M["Spy Master"] = (K) => K.buildHumanoid({
    name: "Spy Master", size: "Medium", helm: "tricorn", helmColor: 0x1a1c24, plumeColor: 0x5c2478,
    skinColor: 0xc29c82, armorColor: 0x1e202c, clothColor: 0x321842, accentColor: 0x66e855, eyeColor: 0x88ff66,
    cape: true, collar: true, rightWeapon: "rapier", weaponColor: 0x66ee55, weaponGlow: 0x33aa22,
    leftWeapon: "crossbow", width: 0.96, heightMul: 1.04
  });

  // 348: Spined Devil — agile small winged red imp-fiend bristling with launchable flaming tail spines!
  M["Spined Devil"] = (K) => K.buildHumanoid({
    name: "Spined Devil", size: "Small", skinColor: 0x9c2824, armorColor: 0x7c1c1a, clothColor: 0x421010,
    accentColor: 0xff8822, eyeColor: 0xffee22, horns: true, hornScale: 0.95, bareArms: true,
    armEnd: "claw", footEnd: "claw", wings: "bat", wingSpan: 1.95, wingColor: 0x621818,
    tail: true, tailSpines: true, tailTip: "spikes", floating: true, flyHeight: 0.52, width: 0.94, heightMul: 0.86
  });

  // 349: Spirit Naga — sinister crimson-and-violet great serpent with gaunt crazed fanged visage & glowing poison hood
  M["Spirit Naga"] = (K) => {
    const rig = K.createRig("Spirit Naga");
    const scale = K.mat(0x6e2438, { rough: 0.42 });
    const stripe = K.mat(0x3a1228, { rough: 0.45 });
    const glow = K.mat(0xaa44ff, { emissive: 0x8822dd, emissiveIntensity: 1.0 });
    for (let i = 0; i < 6; i++) {
      const ang = i * 0.82;
      K.add(rig.body, K.G.sphere(0.36 - i * 0.02, 10, 8), i % 2 === 0 ? scale : stripe, [Math.cos(ang) * 0.56, 0.34 + i * 0.14, Math.sin(ang) * 0.56]);
    }
    const neck = K.grp('neck'); neck.position.set(0, 1.15, 0.24);
    K.add(neck, K.G.cyl(0.24, 0.32, 1.15, 9), scale, [0, 0.52, 0.12], [0.22, 0, 0]);
    K.add(neck, K.G.sphere(0.58, 10, 8), stripe, [0, 0.94, 0.04], null, [1.3, 1.08, 0.22]);
    const { head, jaw } = K.makeHumanoidHead({ scale: 0.95, skinMat: K.mat(0x8a7882), accentMat: stripe, eyeMat: glow, hairMat: K.mat(0x1c141c), tusks: true });
    head.position.set(0, 1.12, 0.28);
    neck.add(head); rig.body.add(neck); rig.neck = neck; rig.head = head; rig.jaw = jaw;
    const tail = K.makeChain(6, 0.24, 0.05, 0.36, scale, { dir: [0, 0, -1], spines: true, spineMat: glow, name: 'tail' });
    tail.position.set(0, 0.32, -0.58); rig.body.add(tail); rig.tail = tail;
    return K.finalize(rig, "Large");
  };

  // 350: Sprite — armored leaf-clad tiny woodland scout with dragonfly wings, needle rapier & enchanting bow!
  M["Sprite"] = (K) => K.buildHumanoid({
    name: "Sprite", size: "Tiny", skinColor: 0xd8c6a8, armorColor: 0x3c6e34, clothColor: 0x528842,
    accentColor: 0xd8b448, eyeColor: 0x77ff66, hairColor: 0x48321c, ears: "pointed",
    wings: "insect", wingSpan: 2.05, wingColor: 0xc2f2d8,
    rightWeapon: "rapier", leftWeapon: "bow", floating: true, flyHeight: 0.65, width: 0.84, heightMul: 0.86
  });

  // 351: Stirge — jewel-sharp bloodsucking bat-mosquito horror with engorged segmented crimson thorax, banded needle proboscis, curved pincer-legs & veined bat wings!
  M["Stirge"] = (K) => {
    const rig = K.createRig("Stirge");
    const hide = K.mat(0x882c28, { rough: 0.44, tex: 'chitin' });
    const belly = K.mat(0xb83834, { rough: 0.30, tex: 'skinSmooth' });
    const mem = K.mat(0x521e22, { rough: 0.62, tex: 'membrane', doubleSided: true });
    const needle = K.mat(0x1e1416, { rough: 0.24, metal: 0.35, tex: 'bone' });
    const eyeM = K.mat(0xffcc22, { emissive: 0xff8800, emissiveIntensity: 1.05, tex: 'none' });
    rig.floating = true; rig.flyHeight = 0.45;
    // Tapered segmented mosquito-bat body + engorged blood sac abdomen
    const bodyGeo = K.lathe([[0.02, -0.58], [0.22, -0.34], [0.34, -0.04], [0.26, 0.28], [0.16, 0.46], [0.01, 0.52]], 10);
    K.add(rig.body, bodyGeo, hide, [0, 0.66, 0], [Math.PI / 2 - 0.18, 0, 0]);
    K.add(rig.body, K.G.sphere(0.24, 9, 7), belly, [0, 0.58, -0.26], null, [0.95, 0.90, 1.25]);
    const head = K.grp('head'); head.position.set(0, 0.74, 0.48);
    K.add(head, K.G.sphere(0.18, 8, 6), hide, [0, 0, 0], null, [1.0, 0.92, 1.12]);
    // Long sharp blood-siphon needle proboscis
    K.add(head, K.taperTube([[0, -0.02, 0.12], [0, -0.06, 0.52], [0, -0.14, 0.88]], 0.042, 0.008, 6, 7), needle);
    K.addDetailedEye(head, 0.072, eyeM, [-0.12, 0.06, 0.10], { noSocket: true, lean: true });
    K.addDetailedEye(head, 0.072, eyeM, [0.12, 0.06, 0.10], { noSocket: true, lean: true });
    rig.body.add(head); rig.head = head;
    const wL = K.makeWing('bat', 1.65, 0.82, hide, mem, -1, [0.12, 0.22, 0]);
    const wR = K.makeWing('bat', 1.65, 0.82, hide, mem, 1, [0.12, -0.22, 0]);
    wL.position.set(-0.22, 0.74, 0.04); wR.position.set(0.22, 0.74, 0.04);
    rig.body.add(wL, wR); rig.leftWing = wL; rig.rightWing = wR;
    // 4 curved clutching barbed insect legs
    for (let i = 0; i < 4; i++) {
      const sx = i % 2 === 0 ? -1 : 1;
      const zOff = 0.18 - Math.floor(i / 2) * 0.28;
      const lg = K.makeCurvedTentacle([[0, 0, 0], [sx * 0.22, -0.14, 0.08], [sx * 0.10, -0.44, 0.22]], 0.032, 0.012, needle, { tip: 'claw', tipMat: needle, name: 'stLeg_' + i });
      lg.position.set(sx * 0.16, 0.52, zOff);
      rig.body.add(lg); rig.extraLegs.push(lg);
    }
    return K.finalize(rig, "Tiny");
  };

  // 352: Swarm of Stirges — swirling aerial flock of 9 bloodthirsty needle-beaked stirges
  M["Swarm of Stirges"] = (K) => {
    const rig = K.createRig("Swarm of Stirges");
    const hide = K.mat(0x78302c, { rough: 0.68 });
    const wing = K.mat(0x4c1c20, { rough: 0.72, doubleSided: true });
    rig.floating = true; rig.flyHeight = 0.65;
    for (let i = 0; i < 9; i++) {
      const ang = (i / 9) * Math.PI * 2;
      const r = i === 0 ? 0 : 0.45 + (i % 3) * 0.22;
      const b = K.grp('stirge_' + i);
      b.position.set(Math.cos(ang) * r, 0.55 + (i % 3) * 0.35, Math.sin(ang) * r);
      b.rotation.y = ang + 1.1;
      K.add(b, K.G.sphere(0.14, 7, 5), hide, [0, 0, 0], null, [0.8, 0.8, 1.3]);
      K.add(b, K.G.cone(0.025, 0.28, 4), K.mat(0x1c1416), [0, 0, 0.22], [Math.PI / 2, 0, 0]);
      K.add(b, K.G.box(0.56, 0.03, 0.22), wing, [0, 0.04, 0]);
      rig.body.add(b); rig.eyestalks.push(b);
    }
    rig.head = rig.body;
    return K.finalize(rig, "Medium");
  };

  // 353: Stone Giant — REBUILT chiseled granite-skinned mountain ascetic giant with rugged stone texture, weathered leather cross-harness & kilt, granite pauldron & runic greatclub rested back over shoulder!
  M["Stone Giant"] = (K) => K.buildHumanoid({
    name: "Stone Giant", size: "Huge", faceStyle: "giant", skinColor: 0x7e8388, skinRough: 0.94, skinTex: "stone",
    armorColor: 0x5c4632, armorMetal: 0.08, armorRough: 0.88, armorTex: "hide",
    clothColor: 0x443426, accentColor: 0xb6a27c, eyeColor: 0xd8c690, predatorEyes: true,
    bareArms: true, rightArmPose: [-1.35], weaponPose: "shoulder",
    rightWeapon: "greatclub", weaponColor: 0x6e737a, weaponScale: 1.18,
    width: 1.18, heightMul: 1.32,
    extraFn: (rig, torso, ctx) => {
      const granite = K.mat(0x6c7178, { rough: 0.94, tex: 'stone', flat: true });
      const leather = K.mat(0x4c3624, { rough: 0.86, tex: 'hide' });
      const buckle = K.mat(0xc2a872, { rough: 0.36, metal: 0.65, tex: 'metal' });
      // Weathered diagonal leather cross-harness strap + heavy mineral chest clasp
      K.add(torso, K.G.box(0.14, 0.96, 0.56), leather, [0, 0.48, 0.02], [0, 0, -0.58]);
      K.add(torso, K.G.box(0.12, 0.94, 0.54), leather, [0, 0.48, 0.02], [0, 0, 0.58]);
      K.add(torso, K.G.oct(0.12, 0), buckle, [0, 0.48, 0.30], [0, 0, Math.PI / 4], [1.1, 1.1, 0.45]);
      // Rugged carved granite shoulder-pauldron slab on left shoulder + stony brow/cheekbone planes
      K.add(torso, K.G.craggyRock(0.28), granite, [-0.52, 0.84, 0.02], [0.15, 0.3, 0.25], [1.15, 0.68, 0.95]);
      K.add(rig.head, K.G.craggyRock(0.14), granite, [0, 0.22, 0.20], null, [1.85, 0.42, 0.72]);
      // Heavy hide belt tassets flanking the hips
      for (const sx of [-1, 1]) {
        K.add(torso, K.G.box(0.26, 0.46, 0.14), leather, [sx * 0.28, -0.14, 0.12], [0.08, sx * 0.35, -sx * 0.12]);
      }
    }
  });

  // 354: Stone Golem — carved ancient temple guardian statue of weathered marble & granite with broad rune-etched chest!
  M["Stone Golem"] = (K) => K.buildHumanoid({
    name: "Stone Golem", size: "Large", helm: "knight", helmColor: 0x9c988e, helmMetal: 0.1,
    skinColor: 0x949088, skinRough: 0.92, armorColor: 0x848078, armorRough: 0.92, armorMetal: 0.08,
    clothColor: 0x6a665e, accentColor: 0x77ccff, eyeColor: 0x66ccff, pauldrons: true,
    rightWeapon: "greatsword", weaponColor: 0x8c8880, width: 1.44, heightMul: 1.15
  });

  // 355: Storm Giant — titanic purple-blue-skinned tempest monarch in bronze sea-plate with crackling lightning greatsword!
  M["Storm Giant"] = (K) => K.buildHumanoid({
    name: "Storm Giant", size: "Huge", helm: "crown", helmColor: 0xe6b842, skinColor: 0x5c72a4,
    armorColor: 0xa87c38, armorMetal: 0.78, clothColor: 0x263868, accentColor: 0x66ddff, eyeColor: 0x99eeff,
    hairColor: 0xeaf4ff, beardColor: 0xeaf4ff, cape: true, pauldrons: true,
    rightWeapon: "greatsword", weaponColor: 0x77ddff, weaponGlow: 0x33aaff, weaponScale: 1.28, width: 1.26, heightMul: 1.28
  });

  // 356: Succubus — seductive crimson-winged horned fiend with swept obsidian hair, gossamer cloak & pointed spade tail
  M["Succubus"] = (K) => K.buildHumanoid({
    name: "Succubus", size: "Medium", skinColor: 0xc4949c, armorColor: 0x5c1428, clothColor: 0x7c1832,
    accentColor: 0xf0c248, eyeColor: 0xff44bb, hairColor: 0x1e1420, horns: true, hornScale: 0.75,
    lowerBody: "robe", wings: "bat", wingSpan: 2.15, wingColor: 0x481020, wingBoneColor: 0x7c1828,
    tail: true, tailTip: "spade", width: 0.86, heightMul: 1.04
  });

})(window);
