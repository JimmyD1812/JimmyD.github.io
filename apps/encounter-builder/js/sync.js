/* ============================================================================
   Live Sync Engine — BroadcastChannel + localStorage Fallback
   DM window is the single source of truth. Player window is read-only.
   STRICT PRIVACY GUARD: Exact HP, Max HP, AC, and stat blocks are NEVER
   transmitted to the player view — only normalized hpRatio (0..1) and safe
   display metadata.
   ============================================================================ */
(function (global) {
  'use strict';

  const CHANNEL_NAME = 'jimmyd_encounter_combat_sync_v2';
  const LS_STATE_KEY = 'jimmyd_eb_v2_live_state_snapshot';
  const LS_EVENT_KEY = 'jimmyd_eb_v2_live_event_pulse';
  const LS_REQ_KEY = 'jimmyd_eb_v2_player_request';

  function sanitizeForPlayer(rawState) {
    // Strip ALL numeric combat stats (hp, maxHp, ac, cr, init) so player view can never leak numbers
    const combatants = (rawState.combatants || []).map(c => ({
      id: c.id,
      kind: c.kind, // 'pc' | 'monster'
      displayName: c.kind === 'monster' && c.hideName ? 'Unknown Creature' : c.name,
      modelKey: c.modelKey || c.baseName || c.name,
      size: c.size || 'Medium',
      type: c.type || 'Monstrosity',
      displayed: !!c.displayed,
      isDead: !!c.isDead,
      hpRatio: c.kind === 'monster'
        ? Math.max(0, Math.min(1, (c.maxHp > 0 ? c.hp / c.maxHp : 0)))
        : 1,
      conditions: Array.isArray(c.conditions) ? c.conditions.slice() : [],
      entrance: c.entrance || 'stalk',
      bossMode: !!c.bossMode,
      bossEpithet: c.bossEpithet || '',
      isCustom: !!c.isCustom,
      pngKey: c.pngKey || null,
      pngDataUrl: c.pngDataUrl || null,
      pngMeta: c.pngMeta ? {
        scale: Number(c.pngMeta.scale) || 1,
        yOffset: Number(c.pngMeta.yOffset) || 0,
        flipX: !!c.pngMeta.flipX
      } : null,
      groupCount: Math.max(1, Number(c.groupCount) || parseInt((/\(x(\d+)\)$/.exec(c.name || '') || [])[1], 10) || 1),
      slotIndex: typeof c.slotIndex === 'number' ? c.slotIndex : 0
    }));

    return {
      version: 2,
      timestamp: Date.now(),
      combatActive: !!rawState.combatActive,
      round: Number(rawState.round) || 1,
      activeId: rawState.activeId || null,
      turnOrder: combatants.filter(c => !c.isDead).map(c => ({
        id: c.id,
        kind: c.kind,
        displayName: c.displayName,
        displayed: c.kind === 'pc' ? true : c.displayed
      })),
      // Grouped combatants (one tracker row, pooled HP) expand to one
      // stage copy per creature. Damage drains copies in sequence: copy i
      // shows the slice of the pooled HP bar that belongs to it, and dies
      // when its slice empties.
      displayedMonsters: combatants
        .filter(c => c.kind === 'monster' && c.displayed)
        .flatMap(c => {
          if (c.groupCount <= 1) return [c];
          const cleanName = c.displayName.replace(/\s*\(x\d+\)$/, '');
          return Array.from({ length: c.groupCount }, (_, i) => {
            const slice = Math.max(0, Math.min(1, c.hpRatio * c.groupCount - i));
            return {
              ...c,
              id: c.id + '#' + i,
              groupId: c.id,
              displayName: cleanName,
              hpRatio: slice,
              isDead: c.isDead || slice <= 0,
              bossMode: c.bossMode && i === 0
            };
          });
        }),
      activeCombatant: combatants.find(c => c.id === rawState.activeId) || null,
      scene: {
        environment: (rawState.scene && rawState.scene.environment) || 'dungeon',
        lighting: (rawState.scene && rawState.scene.lighting) || 'torchlit',
        weather: (rawState.scene && rawState.scene.weather) || 'none',
        cameraPreset: (rawState.scene && rawState.scene.cameraPreset) || 'wide',
        audioEnabled: !!(rawState.scene && rawState.scene.audioEnabled)
      }
    };
  }

  function createSync(role, handlers) {
    let channel = null;
    try {
      if (typeof BroadcastChannel !== 'undefined') {
        channel = new BroadcastChannel(CHANNEL_NAME);
      }
    } catch (_) {
      channel = null;
    }

    let lastSeenEventId = '';

    function emitMessage(msg) {
      if (channel) {
        try { channel.postMessage(msg); } catch (_) {}
      }
      // Always mirror to localStorage fallback so cross-tab sync works even if BC fails
      try {
        if (msg.type === 'FULL_STATE') {
          localStorage.setItem(LS_STATE_KEY, JSON.stringify(msg));
        } else if (msg.type === 'ANIM_EVENT') {
          localStorage.setItem(LS_EVENT_KEY, JSON.stringify(msg));
        } else if (msg.type === 'REQUEST_STATE' || msg.type === 'PLAYER_PING') {
          localStorage.setItem(LS_REQ_KEY, JSON.stringify(msg));
        }
      } catch (_) {}
    }

    function handleIncoming(msg) {
      if (!msg || !msg.type) return;
      if (role === 'dm') {
        if (msg.type === 'REQUEST_STATE' && handlers.onPlayerRequest) {
          handlers.onPlayerRequest(msg);
        } else if (msg.type === 'PLAYER_PING' && handlers.onPlayerPing) {
          handlers.onPlayerPing(msg);
        }
      } else if (role === 'player') {
        if (msg.type === 'FULL_STATE' && handlers.onFullState) {
          handlers.onFullState(msg.payload);
        } else if (msg.type === 'ANIM_EVENT' && handlers.onAnimEvent) {
          if (msg.eventId && msg.eventId === lastSeenEventId) return;
          lastSeenEventId = msg.eventId || '';
          handlers.onAnimEvent(msg.payload);
        }
      }
    }

    if (channel) {
      channel.onmessage = (e) => handleIncoming(e.data);
    }

    global.addEventListener('storage', (e) => {
      if (!e.newValue) return;
      try {
        if (role === 'player' && (e.key === LS_STATE_KEY || e.key === LS_EVENT_KEY)) {
          handleIncoming(JSON.parse(e.newValue));
        } else if (role === 'dm' && e.key === LS_REQ_KEY) {
          handleIncoming(JSON.parse(e.newValue));
        }
      } catch (_) {}
    });

    return {
      broadcastState(rawState) {
        const sanitized = sanitizeForPlayer(rawState);
        emitMessage({ type: 'FULL_STATE', payload: sanitized, ts: Date.now() });
        return sanitized;
      },
      broadcastEvent(eventPayload) {
        const eventId = Date.now() + '_' + Math.random().toString(36).slice(2, 8);
        emitMessage({ type: 'ANIM_EVENT', eventId, payload: eventPayload, ts: Date.now() });
      },
      requestState() {
        emitMessage({ type: 'REQUEST_STATE', ts: Date.now() });
        // Also immediately hydrate from last localStorage snapshot if present
        try {
          const raw = localStorage.getItem(LS_STATE_KEY);
          if (raw) {
            const parsed = JSON.parse(raw);
            if (parsed && parsed.payload && handlers.onFullState) {
              handlers.onFullState(parsed.payload);
            }
          }
        } catch (_) {}
      },
      sendPlayerPing() {
        emitMessage({ type: 'PLAYER_PING', ts: Date.now() });
      },
      sanitizeForPlayer
    };
  }

  global.EBSync = {
    createSync,
    sanitizeForPlayer,
    CHANNEL_NAME
  };
})(window);
