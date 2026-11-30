import { serve } from "@hono/node-server";
import { MemoryKeyRing, MemoryStore } from "../../src/memstore/index.js";
import { createApp } from "./app.js";

const app = createApp({ store: new MemoryStore(), keys: new MemoryKeyRing() });
serve({ fetch: app.fetch, port: 3000 }, (i) => console.log(`http://localhost:${i.port}`));
