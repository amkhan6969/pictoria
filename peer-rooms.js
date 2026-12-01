/* PeerJS transport for public static hosting. */
(function (global) {
  const TOPICS = new Set(['st', 'ch', 'sk', 'gs', 'pk', 'wd', 'en', 'go', 'vt', 'dn']);
  const SIGNAL_TIMEOUT = 15000;

  function roomError(code, message) {
    const error = new Error(message);
    error.code = code;
    return error;
  }

  function peerError(error, hosting) {
    const type = error && (error.type || error.code);
    if (hosting && type === 'unavailable-id') {
      return roomError('unavailable', 'That room code is already in use.');
    }
    if (!hosting && type === 'peer-unavailable') {
      return roomError('not_found', 'No room is using that code.');
    }
    return roomError('connection', (error && error.message) || 'Could not connect to the room.');
  }

  function waitForPeer(peer, hosting) {
    return new Promise((resolve, reject) => {
      let settled = false;
      const timer = setTimeout(() => fail(roomError('connection', 'The room service did not respond.')), SIGNAL_TIMEOUT);
      const cleanup = () => {
        clearTimeout(timer);
        peer.off('open', onOpen);
        peer.off('error', onError);
      };
      const fail = error => {
        if (settled) return;
        settled = true;
        cleanup();
        reject(error);
      };
      const onOpen = id => {
        if (settled) return;
        settled = true;
        cleanup();
        resolve(id);
      };
      const onError = error => fail(peerError(error, hosting));
      peer.on('open', onOpen);
      peer.on('error', onError);
      if (peer.open && peer.id) onOpen(peer.id);
    });
  }

  global.createPictoriaRoomAdapter = function () {
    return {
      async join(roomId, hosting) {
        const Peer = global.Peer;
        if (!Peer) throw roomError('connection', 'The online room library did not load. Check your connection and reload.');
        let peer;
        try {
          peer = hosting ? new Peer(roomId, { debug: 0 }) : new Peer(undefined, { debug: 0 });
        } catch (error) {
          throw peerError(error, hosting);
        }

        let room;
        const pending = [];
        if (hosting) {
          peer.on('connection', conn => {
            if (room) attach(conn, false);
            else pending.push(conn);
          });
        }

        let ownId;
        try {
          ownId = await waitForPeer(peer, hosting);
        } catch (error) {
          peer.destroy();
          throw error;
        }

        const links = new Map();
        const handlers = new Map();
        let presence = null;
        let hostPresence = null;
        let peersHandler = null;
        let previous = new Map();
        let closed = false;

        function snapshot() {
          const mine = { peer: ownId, kind: 'viewer', presence, isMe: true, sameTab: true };
          if (hosting) {
            return [mine, ...Array.from(links.values(), conn => ({
              peer: conn.peer,
              kind: 'viewer',
              presence: conn._pictoriaPresence || null,
              isMe: false,
              sameTab: false
            }))];
          }
          return [mine, {
            peer: roomId,
            kind: 'viewer',
            presence: hostPresence,
            isMe: false,
            sameTab: false
          }];
        }

        function notifyPeers() {
          const peers = snapshot();
          const current = new Map(peers.map(item => [item.peer, item]));
          const joined = peers.filter(item => !previous.has(item.peer));
          const left = Array.from(previous.values()).filter(item => !current.has(item.peer));
          previous = current;
          if (peersHandler) peersHandler({ peers, joined, left });
        }

        function send(conn, message) {
          if (closed || !conn || !conn.open) {
            return Promise.reject(roomError('connection', 'The room connection is closed.'));
          }
          try {
            conn.send(message);
            return Promise.resolve();
          } catch (error) {
            return Promise.reject(peerError(error, hosting));
          }
        }

        function sendPresence(conn) {
          if (!presence) return Promise.resolve();
          return send(conn, { pictoria: 'presence', value: presence });
        }

        function receive(conn, message) {
          if (!message || typeof message !== 'object') return;
          if (message.pictoria === 'presence' && message.value && typeof message.value === 'object') {
            const value = message.value;
            const clean = {
              nm: typeof value.nm === 'string' ? value.nm.replace(/[<>]/g, '').slice(0, 12) : '',
              av: Number.isFinite(+value.av) ? Math.max(0, Math.min(7, Math.floor(+value.av))) : 0,
              h: value.h === 1 ? 1 : 0
            };
            if (hosting) conn._pictoriaPresence = clean;
            else if (conn.peer === roomId) hostPresence = clean;
            notifyPeers();
            if (hosting) sendPresence(conn).catch(() => {});
            return;
          }
          if (message.pictoria !== 'event' || !TOPICS.has(message.topic) ||
              !message.data || typeof message.data !== 'object' || Array.isArray(message.data)) return;
          const event = {
            topic: message.topic,
            data: message.data,
            peer: conn.peer,
            isMe: false,
            sameTab: false,
            local: false
          };
          (handlers.get(message.topic) || []).forEach(handler => handler(event));
        }

        function attach(conn, waitForOpen) {
          let settled = false;
          let timer = null;
          let resolveOpen;
          let rejectOpen;
          const opened = waitForOpen ? new Promise((resolve, reject) => {
            resolveOpen = resolve;
            rejectOpen = reject;
            timer = setTimeout(() => settle(roomError('not_found', 'No room found with that code.')), SIGNAL_TIMEOUT);
          }) : Promise.resolve();
          const onPeerError = error => settle(peerError(error, hosting));
          function settle(error) {
            if (settled) return;
            settled = true;
            clearTimeout(timer);
            if (waitForOpen) peer.off('error', onPeerError);
            if (error) {
              if (waitForOpen) rejectOpen(error);
            } else if (waitForOpen) resolveOpen();
          }
          const onOpen = () => {
            if (closed) {
              conn.close();
              settle(roomError('connection', 'The room was closed.'));
              return;
            }
            if (hosting) {
              const old = links.get(conn.peer);
              if (old && old !== conn) old.close();
            }
            links.set(conn.peer, conn);
            notifyPeers();
            sendPresence(conn).catch(() => {});
            settle();
          };
          conn.on('open', onOpen);
          conn.on('data', message => receive(conn, message));
          conn.on('close', () => {
            if (links.get(conn.peer) === conn) {
              links.delete(conn.peer);
              if (!hosting && conn.peer === roomId) hostPresence = null;
              notifyPeers();
            }
            settle(roomError('connection', 'The room connection closed.'));
          });
          conn.on('error', error => settle(peerError(error, hosting)));
          if (waitForOpen) peer.on('error', onPeerError);
          if (conn.open) onOpen();
          return opened;
        }

        room = {
          peers: snapshot,
          onPeers(handler) {
            peersHandler = handler;
            notifyPeers();
          },
          on(topic, handler) {
            if (!handlers.has(topic)) handlers.set(topic, []);
            handlers.get(topic).push(handler);
          },
          emit(topic, data) {
            if (!TOPICS.has(topic)) return Promise.resolve();
            const targets = hosting
              ? Array.from(links.values())
              : Array.from(links.values()).filter(conn => conn.peer === roomId);
            const message = { pictoria: 'event', topic, data };
            return Promise.all(targets.map(conn => send(conn, message))).then(() => undefined);
          },
          presence(value) {
            presence = {
              nm: typeof value.nm === 'string' ? value.nm.replace(/[<>]/g, '').slice(0, 12) : '',
              av: Number.isFinite(+value.av) ? Math.max(0, Math.min(7, Math.floor(+value.av))) : 0,
              h: value.h === 1 ? 1 : 0
            };
            notifyPeers();
            const targets = hosting
              ? Array.from(links.values())
              : Array.from(links.values()).filter(conn => conn.peer === roomId);
            return Promise.all(targets.map(sendPresence)).then(() => undefined);
          },
          async leave() {
            if (closed) return;
            closed = true;
            links.forEach(conn => conn.close());
            links.clear();
            peer.destroy();
            notifyPeers();
          }
        };

        peer.on('error', () => {});
        if (hosting) {
          pending.splice(0).forEach(conn => attach(conn, false));
        } else {
          const conn = peer.connect(roomId, { reliable: true, serialization: 'json' });
          try {
            await attach(conn, true);
          } catch (error) {
            peer.destroy();
            throw error;
          }
        }
        return room;
      }
    };
  };
})(window);
