const kerberosOid = Buffer.from([0x2a, 0x86, 0x48, 0x86, 0xf7, 0x12, 0x01, 0x02, 0x02]);

export const native = {
  calls: [], libraries: [], handlers: new Map(), names: new Map(), contexts: new Map(), missing: new Set(),
  unavailableLibraries: new Set(), failLoads: false,
  reset() {
    this.calls.length = 0;
    this.libraries.length = 0;
    this.unavailableLibraries.clear();
    this.handlers.clear();
    this.names.clear();
    this.contexts.clear();
    this.missing.clear();
    this.failLoads = false;
  },
};

let nextHandle = 1n;
const handle = () => nextHandle++;
const output = (target, bytes) => {
  const value = Buffer.from(bytes);
  target.length = value.length;
  target.value = value;
};

function invoke(name, args) {
  switch (name) {
    case 'gss_import_name':
      args[3][0] = handle();
      native.names.set(args[3][0], args[1].value.toString());
      break;
    case 'gss_display_name':
      output(args[2], native.names.get(args[1]) ?? '');
      break;
    case 'gss_release_name':
      native.names.delete(args[1][0]);
      args[1][0] = null;
      break;
    case 'gss_acquire_cred':
      args[5][0] = handle();
      args[6][0] = handle();
      break;
    case 'gss_acquire_cred_from':
      args[6][0] = handle();
      args[7][0] = handle();
      break;
    case 'gss_init_sec_context': {
      const current = args[2];
      const first = current[0] === null;
      if (first) { current[0] = handle(); }
      native.contexts.set(current[0], true);
      args[9][0] = { length: kerberosOid.length, elements: kerberosOid };
      args[11][0] = 32;
      output(args[10], first ? 'client-hello' : 'client-finish');
      return first ? 1 : 0;
    }
    case 'gss_accept_sec_context':
      args[1][0] = handle();
      args[5][0] = handle();
      native.names.set(args[5][0], 'user@EXAMPLE.COM');
      args[6][0] = { length: kerberosOid.length, elements: kerberosOid };
      args[8][0] = 32;
      output(args[7], 'server-finish');
      break;
    case 'gss_wrap':
      args[5][0] = 0;
      output(args[6], args[4].value);
      break;
    case 'gss_unwrap':
      args[4][0] = 0;
      output(args[3], args[2].value);
      break;
    case 'gss_delete_sec_context':
      native.contexts.delete(args[1][0]);
      args[1][0] = null;
      break;
    case 'gss_release_buffer':
      args[1].length = 0;
      args[1].value = null;
      break;
    case 'gss_release_cred':
    case 'gss_release_oid_set':
      args[1][0] = null;
      break;
    default:
      throw new Error(`Unexpected native call ${name}`);
  }
  return 0;
}

const runtime = {
  load(name) {
    native.libraries.push(name);
    if (native.failLoads || native.unavailableLibraries.has(name)) { throw new Error('Library unavailable'); }
    return {
      func(name) {
        if (native.missing.has(name)) { throw new Error('Symbol unavailable'); }
        return {
          async(...args) {
            const callback = args.pop();
            native.calls.push(name);
            queueMicrotask(() => {
              try {
                const handler = native.handlers.get(name);
                callback(null, handler ? handler(args) : invoke(name, args));
              } catch (error) {
                callback(error);
              }
            });
          },
        };
      },
    };
  },
  struct: (name) => ({ name }),
  opaque: () => ({}),
  pointer: (...args) => ({ pointer: args }),
  out: (type) => type,
  inout: (type) => type,
  decode: (value, _type, length) => length === undefined ? value : value.subarray(0, length),
};

export default runtime;
