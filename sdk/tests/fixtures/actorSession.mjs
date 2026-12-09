// @bun
const __durableActorsDirname = import.meta.dirname, __durableActorsFilename = import.meta.filename;
var __create = Object.create;
var __defProp = Object.defineProperty;
var __getOwnPropDesc = Object.getOwnPropertyDescriptor;
var __name = (target, name) => {
  Object.defineProperty(target, "name", {
    value: name,
    enumerable: false,
    configurable: true
  });
  return target;
};
var __returnValue = (v) => v;
function __exportSetter(name, newValue) {
  this[name] = __returnValue.bind(null, newValue);
}
var __export = (target, all) => {
  for (var name in all)
    __defProp(target, name, {
      get: all[name],
      enumerable: true,
      configurable: true,
      set: __exportSetter.bind(all, name)
    });
};
var __knownSymbol = (name, symbol) => (symbol = Symbol[name]) ? symbol : Symbol.for("Symbol." + name);
var __typeError = (msg) => {
  throw TypeError(msg);
};
var __defNormalProp = (obj, key, value) => (key in obj) ? __defProp(obj, key, { enumerable: true, configurable: true, writable: true, value }) : obj[key] = value;
var __accessCheck = (obj, member, msg) => member.has(obj) || __typeError("Cannot " + msg);
var __privateIn = (member, obj) => Object(obj) !== obj ? __typeError('Cannot use the "in" operator on this value') : member.has(obj);
var __privateGet = (obj, member, getter) => (__accessCheck(obj, member, "read from private field"), getter ? getter.call(obj) : member.get(obj));
var __privateSet = (obj, member, value, setter) => (__accessCheck(obj, member, "write to private field"), setter ? setter.call(obj, value) : member.set(obj, value), value);
var __privateMethod = (obj, member, method) => (__accessCheck(obj, member, "access private method"), method);
var __decoratorStart = (base) => [, , , __create(base?.[__knownSymbol("metadata")] ?? null)];
var __decoratorStrings = ["class", "method", "getter", "setter", "accessor", "field", "value", "get", "set"];
var __expectFn = (fn) => fn !== undefined && typeof fn !== "function" ? __typeError("Function expected") : fn;
var __decoratorContext = (kind, name, done, metadata, fns) => ({
  kind: __decoratorStrings[kind],
  name,
  metadata,
  addInitializer: (fn) => done._ ? __typeError("Already initialized") : fns.push(__expectFn(fn || null))
});
var __decoratorMetadata = (array, target) => __defNormalProp(target, __knownSymbol("metadata"), array[3]);
var __runInitializers = (array, flags, self, value) => {
  for (var i = 0, fns = array[flags >> 1], n = fns && fns.length;i < n; i++)
    flags & 1 ? fns[i].call(self) : value = fns[i].call(self, value);
  return value;
};
var __decorateElement = (array, flags, name, decorators, target, extra) => {
  var fn, it, done, ctx, access, k = flags & 7, s = !!(flags & 8), p = !!(flags & 16);
  var j = k > 3 ? array.length + 1 : k ? s ? 1 : 2 : 0, key = __decoratorStrings[k + 5];
  var initializers = k > 3 && (array[j - 1] = []), extraInitializers = array[j] || (array[j] = []);
  var desc = k && (!p && !s && (target = target.prototype), k < 5 && (k > 3 || !p) && __getOwnPropDesc(k < 4 ? target : {
    get [name]() {
      return __privateGet(this, extra);
    },
    set [name](x) {
      __privateSet(this, extra, x);
    }
  }, name));
  k ? p && k < 4 && __name(extra, (k > 2 ? "set " : k > 1 ? "get " : "") + name) : __name(target, name);
  for (var i = decorators.length - 1;i >= 0; i--) {
    ctx = __decoratorContext(k, name, done = {}, array[3], extraInitializers);
    if (k) {
      ctx.static = s, ctx.private = p, access = ctx.access = { has: p ? (x) => __privateIn(target, x) : (x) => (name in x) };
      if (k ^ 3)
        access.get = p ? (x) => (k ^ 1 ? __privateGet : __privateMethod)(x, target, k ^ 4 ? extra : desc.get) : (x) => x[name];
      if (k > 2)
        access.set = p ? (x, y) => __privateSet(x, target, y, k ^ 4 ? extra : desc.set) : (x, y) => x[name] = y;
    }
    it = (0, decorators[i])(k ? k < 4 ? p ? extra : desc[key] : k > 4 ? undefined : { get: desc.get, set: desc.set } : target, ctx);
    done._ = 1;
    if (k ^ 4 || it === undefined)
      __expectFn(it) && (k > 4 ? initializers.unshift(it) : k ? p ? extra = it : desc[key] = it : target = it);
    else if (typeof it !== "object" || it === null)
      __typeError("Object expected");
    else
      __expectFn(fn = it.get) && (desc.get = fn), __expectFn(fn = it.set) && (desc.set = fn), __expectFn(fn = it.init) && initializers.unshift(fn);
  }
  return k || __decoratorMetadata(array, target), desc && __defProp(target, name, desc), p ? k ^ 4 ? extra : desc : target;
};

// tests/fixtures/actorSession.ts
var exports_actorSession = {};
__export(exports_actorSession, {
  SessionCounter: () => SessionCounter
});
import { Actor, Persisted } from "/private/tmp/claude-501/-Users-oliviersimard-morissette-Documents-Github-Projects-durable-actors/0933f027-f80d-4cfd-bf27-69cd7603e096/scratchpad/fc02/sdk/dist/index.js";
var _init, _base, _dec;

class SessionCounter extends (_base = Actor) {
  constructor() {
    super(...arguments);
    __runInitializers(_init, 11, this);
  }
  static {
    _init = __decoratorStart(_base);
    __decorateElement(_init, 5, "count", _dec, this);
    __decoratorMetadata(_init, this);
  }
  [(_dec = [
    Persisted
  ], "count")] = __runInitializers(_init, 8, this, 0);
  async increment(amount = 1) {
    this.count += amount;
    return this.count;
  }
  async incrementAtomic() {
    return this.db.transaction(async () => {
      return this.incrementTwice();
    });
  }
  async incrementTwice() {
    this.count++;
    this.count++;
    return this.count;
  }
  async failAfterWrite() {
    this.count++;
    throw new Error("failed after write");
  }
  async failAtomic() {
    return this.db.transaction(async () => {
      return this.failAfterWrite();
    });
  }
  async read() {
    return this.count;
  }
  async onConnect(socket) {
    socket.send({ type: "frames", frames: this.db.exec("SELECT html FROM frames") });
  }
  async stream() {
    this.broadcast({ delta: "first" });
    this.broadcast({ delta: "last" });
    return this.count;
  }
}

// tests/fixtures/.durable-actors-artifact.ts
for (const name of ["SessionCounter"])
  Object.defineProperty(exports_actorSession[name], "name", { value: name });
var schemas = [{ actorName: "SessionCounter", fields: [{ name: "count", persistence: "persisted", private: false, visibility: "private", emittable: false, resource: false }], contract: { version: 1, actorName: "SessionCounter", schema: { $schema: "http://json-schema.org/draft-07/schema#", definitions: { Metadata: { anyOf: [{ $ref: "#/definitions/Type:1" }, { $ref: "#/definitions/Type:2" }, { $ref: "#/definitions/Type:3" }, { $ref: "#/definitions/Type:4" }, { $ref: "#/definitions/Type:5" }, { $ref: "#/definitions/Type:6" }, { $ref: "#/definitions/Type:7" }], title: "JsonValue" }, Incoming: { anyOf: [{ $ref: "#/definitions/Type:1" }, { $ref: "#/definitions/Type:2" }, { $ref: "#/definitions/Type:3" }, { $ref: "#/definitions/Type:4" }, { $ref: "#/definitions/Type:5" }, { $ref: "#/definitions/Type:6" }, { $ref: "#/definitions/Type:7" }], title: "JsonValue" }, Outgoing: { anyOf: [{ $ref: "#/definitions/Type:1" }, { $ref: "#/definitions/Type:2" }, { $ref: "#/definitions/Type:3" }, { $ref: "#/definitions/Type:4" }, { $ref: "#/definitions/Type:5" }, { $ref: "#/definitions/Type:6" }, { $ref: "#/definitions/Type:7" }], title: "JsonValue" }, "Type:1": { type: "null" }, "Type:2": { type: "string" }, "Type:3": { type: "number" }, "Type:4": { type: "boolean", const: false }, "Type:5": { type: "boolean", const: true }, "Type:6": { $ref: "#/definitions/import(%22%2Fprivate%2Ftmp%2Fclaude-501%2F-Users-oliviersimard-morissette-Documents-Github-Projects-durable-actors%2F0933f027-f80d-4cfd-bf27-69cd7603e096%2Fscratchpad%2Ffc02%2Fsdk%2Fdist%2Fjson%22%2C%7Bwith%3A%7B%22resolution-mode%22%3A%22import%22%7D%7D).JsonObject" }, "Type:7": { type: "array", items: { anyOf: [{ $ref: "#/definitions/Type:1" }, { $ref: "#/definitions/Type:2" }, { $ref: "#/definitions/Type:3" }, { $ref: "#/definitions/Type:4" }, { $ref: "#/definitions/Type:5" }, { $ref: "#/definitions/Type:6" }, { $ref: "#/definitions/Type:7" }], title: "JsonValue" } }, 'import("/private/tmp/claude-501/-Users-oliviersimard-morissette-Documents-Github-Projects-durable-actors/0933f027-f80d-4cfd-bf27-69cd7603e096/scratchpad/fc02/sdk/dist/json",{with:{"resolution-mode":"import"}}).JsonValue': { anyOf: [{ $ref: "#/definitions/import(%22%2Fprivate%2Ftmp%2Fclaude-501%2F-Users-oliviersimard-morissette-Documents-Github-Projects-durable-actors%2F0933f027-f80d-4cfd-bf27-69cd7603e096%2Fscratchpad%2Ffc02%2Fsdk%2Fdist%2Fjson%22%2C%7Bwith%3A%7B%22resolution-mode%22%3A%22import%22%7D%7D).JsonObject" }, { type: "array", items: { $ref: "#/definitions/import(%22%2Fprivate%2Ftmp%2Fclaude-501%2F-Users-oliviersimard-morissette-Documents-Github-Projects-durable-actors%2F0933f027-f80d-4cfd-bf27-69cd7603e096%2Fscratchpad%2Ffc02%2Fsdk%2Fdist%2Fjson%22%2C%7Bwith%3A%7B%22resolution-mode%22%3A%22import%22%7D%7D).JsonValue" } }, { type: ["null", "string", "number", "boolean"] }] }, 'import("/private/tmp/claude-501/-Users-oliviersimard-morissette-Documents-Github-Projects-durable-actors/0933f027-f80d-4cfd-bf27-69cd7603e096/scratchpad/fc02/sdk/dist/json",{with:{"resolution-mode":"import"}}).JsonObject': { type: "object", additionalProperties: { $ref: "#/definitions/Outgoing" }, title: "JsonObject" }, State: { type: "object", properties: {}, required: [] } } }, emittable: [] } }];
var version = 1;
export {
  exports_actorSession as actors,
  schemas,
  version
};

//# debugId=FC0FA65179E1812E64756E2164756E21
//# sourceMappingURL=data:application/json;base64,ewogICJ2ZXJzaW9uIjogMywKICAic291cmNlcyI6IFsidGVzdHMvZml4dHVyZXMvYWN0b3JTZXNzaW9uLnRzIiwgInRlc3RzL2ZpeHR1cmVzLy5kdXJhYmxlLWFjdG9ycy1hcnRpZmFjdC50cyJdLAogICJzb3VyY2VzQ29udGVudCI6IFsKICAgICJpbXBvcnQgeyBBY3RvciwgUGVyc2lzdGVkIH0gZnJvbSBcImR1cmFibGUtYWN0b3JzXCJcbmltcG9ydCB0eXBlIHsgQWN0b3JTb2NrZXQgfSBmcm9tIFwiZHVyYWJsZS1hY3RvcnNcIlxuXG5jbGFzcyBTZXNzaW9uQ291bnRlciBleHRlbmRzIEFjdG9yIHtcbiAgICBAUGVyc2lzdGVkIHByaXZhdGUgY291bnQgPSAwXG5cbiAgICBhc3luYyBpbmNyZW1lbnQoYW1vdW50ID0gMSk6IFByb21pc2U8bnVtYmVyPiB7XG4gICAgICAgIHRoaXMuY291bnQgKz0gYW1vdW50XG4gICAgICAgIHJldHVybiB0aGlzLmNvdW50XG4gICAgfVxuXG4gICAgYXN5bmMgaW5jcmVtZW50QXRvbWljKCk6IFByb21pc2U8bnVtYmVyPiB7XG4gICAgICAgIHJldHVybiB0aGlzLmRiLnRyYW5zYWN0aW9uKGFzeW5jICgpID0+IHtcbiAgICAgICAgICAgIHJldHVybiB0aGlzLmluY3JlbWVudFR3aWNlKClcbiAgICAgICAgfSlcbiAgICB9XG5cbiAgICBhc3luYyBpbmNyZW1lbnRUd2ljZSgpOiBQcm9taXNlPG51bWJlcj4ge1xuICAgICAgICB0aGlzLmNvdW50KytcbiAgICAgICAgdGhpcy5jb3VudCsrXG4gICAgICAgIHJldHVybiB0aGlzLmNvdW50XG4gICAgfVxuXG4gICAgYXN5bmMgZmFpbEFmdGVyV3JpdGUoKTogUHJvbWlzZTx2b2lkPiB7XG4gICAgICAgIHRoaXMuY291bnQrK1xuICAgICAgICB0aHJvdyBuZXcgRXJyb3IoXCJmYWlsZWQgYWZ0ZXIgd3JpdGVcIilcbiAgICB9XG5cbiAgICBhc3luYyBmYWlsQXRvbWljKCk6IFByb21pc2U8dm9pZD4ge1xuICAgICAgICByZXR1cm4gdGhpcy5kYi50cmFuc2FjdGlvbihhc3luYyAoKSA9PiB7XG4gICAgICAgICAgICByZXR1cm4gdGhpcy5mYWlsQWZ0ZXJXcml0ZSgpXG4gICAgICAgIH0pXG4gICAgfVxuXG4gICAgYXN5bmMgcmVhZCgpOiBQcm9taXNlPG51bWJlcj4ge1xuICAgICAgICByZXR1cm4gdGhpcy5jb3VudFxuICAgIH1cblxuICAgIGFzeW5jIG9uQ29ubmVjdChzb2NrZXQ6IEFjdG9yU29ja2V0KTogUHJvbWlzZTx2b2lkPiB7XG4gICAgICAgIHNvY2tldC5zZW5kKHsgdHlwZTogXCJmcmFtZXNcIiwgZnJhbWVzOiB0aGlzLmRiLmV4ZWM8eyBodG1sOiBzdHJpbmcgfT4oXCJTRUxFQ1QgaHRtbCBGUk9NIGZyYW1lc1wiKSB9KVxuICAgIH1cblxuICAgIGFzeW5jIHN0cmVhbSgpOiBQcm9taXNlPG51bWJlcj4ge1xuICAgICAgICB0aGlzLmJyb2FkY2FzdCh7IGRlbHRhOiBcImZpcnN0XCIgfSlcbiAgICAgICAgdGhpcy5icm9hZGNhc3QoeyBkZWx0YTogXCJsYXN0XCIgfSlcbiAgICAgICAgcmV0dXJuIHRoaXMuY291bnRcbiAgICB9XG59XG5cbmV4cG9ydCB7IFNlc3Npb25Db3VudGVyIH1cbiIsCiAgICAiaW1wb3J0ICogYXMgYWN0b3JzIGZyb20gXCIvcHJpdmF0ZS90bXAvY2xhdWRlLTUwMS8tVXNlcnMtb2xpdmllcnNpbWFyZC1tb3Jpc3NldHRlLURvY3VtZW50cy1HaXRodWItUHJvamVjdHMtZHVyYWJsZS1hY3RvcnMvMDkzM2YwMjctZjgwZC00Y2ZkLWJmMjctNjljZDc2MDNlMDk2L3NjcmF0Y2hwYWQvZmMwMi9zZGsvdGVzdHMvZml4dHVyZXMvYWN0b3JTZXNzaW9uLnRzXCI7XG4gICAgICAgIGZvciAoY29uc3QgbmFtZSBvZiBbXCJTZXNzaW9uQ291bnRlclwiXSlcbiAgICAgICAgICAgIE9iamVjdC5kZWZpbmVQcm9wZXJ0eShhY3RvcnNbbmFtZV0sIFwibmFtZVwiLCB7IHZhbHVlOiBuYW1lIH0pO1xuICAgICAgICBleHBvcnQgeyBhY3RvcnMgfTtcbiAgICAgICAgZXhwb3J0IGNvbnN0IHNjaGVtYXMgPSBbe1wiYWN0b3JOYW1lXCI6XCJTZXNzaW9uQ291bnRlclwiLFwiZmllbGRzXCI6W3tcIm5hbWVcIjpcImNvdW50XCIsXCJwZXJzaXN0ZW5jZVwiOlwicGVyc2lzdGVkXCIsXCJwcml2YXRlXCI6ZmFsc2UsXCJ2aXNpYmlsaXR5XCI6XCJwcml2YXRlXCIsXCJlbWl0dGFibGVcIjpmYWxzZSxcInJlc291cmNlXCI6ZmFsc2V9XSxcImNvbnRyYWN0XCI6e1widmVyc2lvblwiOjEsXCJhY3Rvck5hbWVcIjpcIlNlc3Npb25Db3VudGVyXCIsXCJzY2hlbWFcIjp7XCIkc2NoZW1hXCI6XCJodHRwOi8vanNvbi1zY2hlbWEub3JnL2RyYWZ0LTA3L3NjaGVtYSNcIixcImRlZmluaXRpb25zXCI6e1wiTWV0YWRhdGFcIjp7XCJhbnlPZlwiOlt7XCIkcmVmXCI6XCIjL2RlZmluaXRpb25zL1R5cGU6MVwifSx7XCIkcmVmXCI6XCIjL2RlZmluaXRpb25zL1R5cGU6MlwifSx7XCIkcmVmXCI6XCIjL2RlZmluaXRpb25zL1R5cGU6M1wifSx7XCIkcmVmXCI6XCIjL2RlZmluaXRpb25zL1R5cGU6NFwifSx7XCIkcmVmXCI6XCIjL2RlZmluaXRpb25zL1R5cGU6NVwifSx7XCIkcmVmXCI6XCIjL2RlZmluaXRpb25zL1R5cGU6NlwifSx7XCIkcmVmXCI6XCIjL2RlZmluaXRpb25zL1R5cGU6N1wifV0sXCJ0aXRsZVwiOlwiSnNvblZhbHVlXCJ9LFwiSW5jb21pbmdcIjp7XCJhbnlPZlwiOlt7XCIkcmVmXCI6XCIjL2RlZmluaXRpb25zL1R5cGU6MVwifSx7XCIkcmVmXCI6XCIjL2RlZmluaXRpb25zL1R5cGU6MlwifSx7XCIkcmVmXCI6XCIjL2RlZmluaXRpb25zL1R5cGU6M1wifSx7XCIkcmVmXCI6XCIjL2RlZmluaXRpb25zL1R5cGU6NFwifSx7XCIkcmVmXCI6XCIjL2RlZmluaXRpb25zL1R5cGU6NVwifSx7XCIkcmVmXCI6XCIjL2RlZmluaXRpb25zL1R5cGU6NlwifSx7XCIkcmVmXCI6XCIjL2RlZmluaXRpb25zL1R5cGU6N1wifV0sXCJ0aXRsZVwiOlwiSnNvblZhbHVlXCJ9LFwiT3V0Z29pbmdcIjp7XCJhbnlPZlwiOlt7XCIkcmVmXCI6XCIjL2RlZmluaXRpb25zL1R5cGU6MVwifSx7XCIkcmVmXCI6XCIjL2RlZmluaXRpb25zL1R5cGU6MlwifSx7XCIkcmVmXCI6XCIjL2RlZmluaXRpb25zL1R5cGU6M1wifSx7XCIkcmVmXCI6XCIjL2RlZmluaXRpb25zL1R5cGU6NFwifSx7XCIkcmVmXCI6XCIjL2RlZmluaXRpb25zL1R5cGU6NVwifSx7XCIkcmVmXCI6XCIjL2RlZmluaXRpb25zL1R5cGU6NlwifSx7XCIkcmVmXCI6XCIjL2RlZmluaXRpb25zL1R5cGU6N1wifV0sXCJ0aXRsZVwiOlwiSnNvblZhbHVlXCJ9LFwiVHlwZToxXCI6e1widHlwZVwiOlwibnVsbFwifSxcIlR5cGU6MlwiOntcInR5cGVcIjpcInN0cmluZ1wifSxcIlR5cGU6M1wiOntcInR5cGVcIjpcIm51bWJlclwifSxcIlR5cGU6NFwiOntcInR5cGVcIjpcImJvb2xlYW5cIixcImNvbnN0XCI6ZmFsc2V9LFwiVHlwZTo1XCI6e1widHlwZVwiOlwiYm9vbGVhblwiLFwiY29uc3RcIjp0cnVlfSxcIlR5cGU6NlwiOntcIiRyZWZcIjpcIiMvZGVmaW5pdGlvbnMvaW1wb3J0KCUyMiUyRnByaXZhdGUlMkZ0bXAlMkZjbGF1ZGUtNTAxJTJGLVVzZXJzLW9saXZpZXJzaW1hcmQtbW9yaXNzZXR0ZS1Eb2N1bWVudHMtR2l0aHViLVByb2plY3RzLWR1cmFibGUtYWN0b3JzJTJGMDkzM2YwMjctZjgwZC00Y2ZkLWJmMjctNjljZDc2MDNlMDk2JTJGc2NyYXRjaHBhZCUyRmZjMDIlMkZzZGslMkZkaXN0JTJGanNvbiUyMiUyQyU3QndpdGglM0ElN0IlMjJyZXNvbHV0aW9uLW1vZGUlMjIlM0ElMjJpbXBvcnQlMjIlN0QlN0QpLkpzb25PYmplY3RcIn0sXCJUeXBlOjdcIjp7XCJ0eXBlXCI6XCJhcnJheVwiLFwiaXRlbXNcIjp7XCJhbnlPZlwiOlt7XCIkcmVmXCI6XCIjL2RlZmluaXRpb25zL1R5cGU6MVwifSx7XCIkcmVmXCI6XCIjL2RlZmluaXRpb25zL1R5cGU6MlwifSx7XCIkcmVmXCI6XCIjL2RlZmluaXRpb25zL1R5cGU6M1wifSx7XCIkcmVmXCI6XCIjL2RlZmluaXRpb25zL1R5cGU6NFwifSx7XCIkcmVmXCI6XCIjL2RlZmluaXRpb25zL1R5cGU6NVwifSx7XCIkcmVmXCI6XCIjL2RlZmluaXRpb25zL1R5cGU6NlwifSx7XCIkcmVmXCI6XCIjL2RlZmluaXRpb25zL1R5cGU6N1wifV0sXCJ0aXRsZVwiOlwiSnNvblZhbHVlXCJ9fSxcImltcG9ydChcXFwiL3ByaXZhdGUvdG1wL2NsYXVkZS01MDEvLVVzZXJzLW9saXZpZXJzaW1hcmQtbW9yaXNzZXR0ZS1Eb2N1bWVudHMtR2l0aHViLVByb2plY3RzLWR1cmFibGUtYWN0b3JzLzA5MzNmMDI3LWY4MGQtNGNmZC1iZjI3LTY5Y2Q3NjAzZTA5Ni9zY3JhdGNocGFkL2ZjMDIvc2RrL2Rpc3QvanNvblxcXCIse3dpdGg6e1xcXCJyZXNvbHV0aW9uLW1vZGVcXFwiOlxcXCJpbXBvcnRcXFwifX0pLkpzb25WYWx1ZVwiOntcImFueU9mXCI6W3tcIiRyZWZcIjpcIiMvZGVmaW5pdGlvbnMvaW1wb3J0KCUyMiUyRnByaXZhdGUlMkZ0bXAlMkZjbGF1ZGUtNTAxJTJGLVVzZXJzLW9saXZpZXJzaW1hcmQtbW9yaXNzZXR0ZS1Eb2N1bWVudHMtR2l0aHViLVByb2plY3RzLWR1cmFibGUtYWN0b3JzJTJGMDkzM2YwMjctZjgwZC00Y2ZkLWJmMjctNjljZDc2MDNlMDk2JTJGc2NyYXRjaHBhZCUyRmZjMDIlMkZzZGslMkZkaXN0JTJGanNvbiUyMiUyQyU3QndpdGglM0ElN0IlMjJyZXNvbHV0aW9uLW1vZGUlMjIlM0ElMjJpbXBvcnQlMjIlN0QlN0QpLkpzb25PYmplY3RcIn0se1widHlwZVwiOlwiYXJyYXlcIixcIml0ZW1zXCI6e1wiJHJlZlwiOlwiIy9kZWZpbml0aW9ucy9pbXBvcnQoJTIyJTJGcHJpdmF0ZSUyRnRtcCUyRmNsYXVkZS01MDElMkYtVXNlcnMtb2xpdmllcnNpbWFyZC1tb3Jpc3NldHRlLURvY3VtZW50cy1HaXRodWItUHJvamVjdHMtZHVyYWJsZS1hY3RvcnMlMkYwOTMzZjAyNy1mODBkLTRjZmQtYmYyNy02OWNkNzYwM2UwOTYlMkZzY3JhdGNocGFkJTJGZmMwMiUyRnNkayUyRmRpc3QlMkZqc29uJTIyJTJDJTdCd2l0aCUzQSU3QiUyMnJlc29sdXRpb24tbW9kZSUyMiUzQSUyMmltcG9ydCUyMiU3RCU3RCkuSnNvblZhbHVlXCJ9fSx7XCJ0eXBlXCI6W1wibnVsbFwiLFwic3RyaW5nXCIsXCJudW1iZXJcIixcImJvb2xlYW5cIl19XX0sXCJpbXBvcnQoXFxcIi9wcml2YXRlL3RtcC9jbGF1ZGUtNTAxLy1Vc2Vycy1vbGl2aWVyc2ltYXJkLW1vcmlzc2V0dGUtRG9jdW1lbnRzLUdpdGh1Yi1Qcm9qZWN0cy1kdXJhYmxlLWFjdG9ycy8wOTMzZjAyNy1mODBkLTRjZmQtYmYyNy02OWNkNzYwM2UwOTYvc2NyYXRjaHBhZC9mYzAyL3Nkay9kaXN0L2pzb25cXFwiLHt3aXRoOntcXFwicmVzb2x1dGlvbi1tb2RlXFxcIjpcXFwiaW1wb3J0XFxcIn19KS5Kc29uT2JqZWN0XCI6e1widHlwZVwiOlwib2JqZWN0XCIsXCJhZGRpdGlvbmFsUHJvcGVydGllc1wiOntcIiRyZWZcIjpcIiMvZGVmaW5pdGlvbnMvT3V0Z29pbmdcIn0sXCJ0aXRsZVwiOlwiSnNvbk9iamVjdFwifSxcIlN0YXRlXCI6e1widHlwZVwiOlwib2JqZWN0XCIsXCJwcm9wZXJ0aWVzXCI6e30sXCJyZXF1aXJlZFwiOltdfX19LFwiZW1pdHRhYmxlXCI6W119fV07XG4gICAgICAgIGV4cG9ydCBjb25zdCB2ZXJzaW9uID0gMTsiCiAgXSwKICAibWFwcGluZ3MiOiAiOzs7Ozs7Ozs7Ozs7Ozs7Ozs7Ozs7Ozs7Ozs7Ozs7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UyxFQUFDLE1BQU8sU0FBUSxHQUFFLFVBQVMsRUFBQyxNQUFPLFNBQVEsR0FBRSxVQUFTLEVBQUMsTUFBTyxXQUFVLE9BQVEsTUFBSyxHQUFFLFVBQVMsRUFBQyxNQUFPLFdBQVUsT0FBUSxLQUFJLEdBQUUsVUFBUyxFQUFDLE1BQU8sMlJBQTBSLEdBQUUsVUFBUyxFQUFDLE1BQU8sU0FBUSxPQUFRLEVBQUMsT0FBUSxDQUFDLEVBQUMsTUFBTyx1QkFBc0IsR0FBRSxFQUFDLE1BQU8sdUJBQXNCLEdBQUUsRUFBQyxNQUFPLHVCQUFzQixHQUFFLEVBQUMsTUFBTyx1QkFBc0IsR0FBRSxFQUFDLE1BQU8sdUJBQXNCLEdBQUUsRUFBQyxNQUFPLHVCQUFzQixHQUFFLEVBQUMsTUFBTyx1QkFBc0IsQ0FBQyxHQUFFLE9BQVEsWUFBVyxFQUFDLEdBQUUsK05BQW9PLEVBQUMsT0FBUSxDQUFDLEVBQUMsTUFBTywyUkFBMFIsR0FBRSxFQUFDLE1BQU8sU0FBUSxPQUFRLEVBQUMsTUFBTywwUkFBeVIsRUFBQyxHQUFFLEVBQUMsTUFBTyxDQUFDLFFBQU8sVUFBUyxVQUFTLFNBQVMsRUFBQyxDQUFDLEVBQUMsR0FBRSxnT0FBcU8sRUFBQyxNQUFPLFVBQVMsc0JBQXVCLEVBQUMsTUFBTyx5QkFBd0IsR0FBRSxPQUFRLGFBQVksR0FBRSxPQUFRLEVBQUMsTUFBTyxVQUFTLFlBQWEsQ0FBQyxHQUFFLFVBQVcsQ0FBQyxFQUFDLEVBQUMsRUFBQyxHQUFFLFdBQVksQ0FBQyxFQUFDLEVBQUMsQ0FBQztBQUNobEcsSUFBTSxVQUFVOyIsCiAgImRlYnVnSWQiOiAiRkMwRkE2NTE3OUUxODEyRTY0NzU2RTIxNjQ3NTZFMjEiLAogICJuYW1lcyI6IFtdCn0=
