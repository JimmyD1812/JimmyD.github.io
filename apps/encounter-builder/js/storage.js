/* ============================================================================
   Storage Layer — localStorage + IndexedDB
   Persists encounter, party roster, combat state, scene settings, saved
   encounters, custom homebrew monsters, and uploaded PNG tokens (IndexedDB).
   ============================================================================ */
(function (global) {
  'use strict';

  const LS_PREFIX = 'jimmyd_eb_v2_';
  const DB_NAME = 'jimmyd_encounter_builder_db';
  const DB_VERSION = 1;
  const PNG_STORE = 'png_tokens';

  let dbPromise = null;

  function openDB() {
    if (dbPromise) return dbPromise;
    dbPromise = new Promise((resolve, reject) => {
      if (!global.indexedDB) {
        resolve(null);
        return;
      }
      const req = indexedDB.open(DB_NAME, DB_VERSION);
      req.onupgradeneeded = (e) => {
        const db = e.target.result;
        if (!db.objectStoreNames.contains(PNG_STORE)) {
          db.createObjectStore(PNG_STORE, { keyPath: 'key' });
        }
      };
      req.onsuccess = () => resolve(req.result);
      req.onerror = () => resolve(null);
    });
    return dbPromise;
  }

  function lsGet(key, fallback) {
    try {
      const raw = localStorage.getItem(LS_PREFIX + key);
      if (raw == null) return fallback;
      return JSON.parse(raw);
    } catch (_) {
      return fallback;
    }
  }

  function lsSet(key, value) {
    try {
      localStorage.setItem(LS_PREFIX + key, JSON.stringify(value));
      return true;
    } catch (_) {
      return false;
    }
  }

  function lsRemove(key) {
    try {
      localStorage.removeItem(LS_PREFIX + key);
    } catch (_) {}
  }

  async function savePngToken(key, record) {
    // record: { key, dataUrl, scale, yOffset, flipX, updatedAt }
    const entry = Object.assign({
      key,
      scale: 1.0,
      yOffset: 0,
      flipX: false,
      updatedAt: Date.now()
    }, record);
    const db = await openDB();
    if (db) {
      return new Promise((resolve) => {
        try {
          const tx = db.transaction(PNG_STORE, 'readwrite');
          tx.objectStore(PNG_STORE).put(entry);
          tx.oncomplete = () => resolve(entry);
          tx.onerror = () => resolve(entry);
        } catch (_) {
          resolve(entry);
        }
      });
    }
    // Fallback if IndexedDB unavailable
    lsSet('png_' + key, entry);
    return entry;
  }

  async function getPngToken(key) {
    const db = await openDB();
    if (db) {
      return new Promise((resolve) => {
        try {
          const tx = db.transaction(PNG_STORE, 'readonly');
          const req = tx.objectStore(PNG_STORE).get(key);
          req.onsuccess = () => resolve(req.result || null);
          req.onerror = () => resolve(null);
        } catch (_) {
          resolve(null);
        }
      });
    }
    return lsGet('png_' + key, null);
  }

  async function getAllPngTokens() {
    const db = await openDB();
    if (db) {
      return new Promise((resolve) => {
        try {
          const tx = db.transaction(PNG_STORE, 'readonly');
          const req = tx.objectStore(PNG_STORE).getAll();
          req.onsuccess = () => {
            const map = {};
            (req.result || []).forEach(r => { map[r.key] = r; });
            resolve(map);
          };
          req.onerror = () => resolve({});
        } catch (_) {
          resolve({});
        }
      });
    }
    return {};
  }

  async function deletePngToken(key) {
    const db = await openDB();
    if (db) {
      return new Promise((resolve) => {
        try {
          const tx = db.transaction(PNG_STORE, 'readwrite');
          tx.objectStore(PNG_STORE).delete(key);
          tx.oncomplete = () => resolve(true);
          tx.onerror = () => resolve(false);
        } catch (_) {
          resolve(false);
        }
      });
    }
    lsRemove('png_' + key);
    return true;
  }

  global.EBStorage = {
    get: lsGet,
    set: lsSet,
    remove: lsRemove,
    savePngToken,
    getPngToken,
    getAllPngTokens,
    deletePngToken
  };
})(window);
