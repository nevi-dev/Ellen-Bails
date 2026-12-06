import { DEFAULT_CONNECTION_CONFIG } from '../Defaults/index.js';
import { installEllenImprovements } from '../ellen/apply.js';
import { makeCommunitiesSocket } from './communities.js';
// export the last socket layer
const makeWASocket = (config) => {
    const newConfig = {
        ...DEFAULT_CONNECTION_CONFIG,
        ...config
    };
    const sock = makeCommunitiesSocket(newConfig);
    // @nevi-dev/Ellen-Bails: caché inteligente + watchdog de stream
    try {
        installEllenImprovements(sock, newConfig);
    }
    catch (err) {
        newConfig.logger?.error?.({ err }, '[ellen-bails] no se pudo instalar el núcleo');
    }
    return sock;
};
export default makeWASocket;
//# sourceMappingURL=index.js.map
