import { BaseAggregate, defineEvent, type EventOf } from "../src/core/index.js";

export const Registered = defineEvent<{ email: string; name: string }>()("user.registered", {
  pii: ["email", "name"],
});
export const EmailChanged = defineEvent<{ email: string }>()("user.email_changed", {
  pii: ["email"],
});
export const ErasureRequested = defineEvent()("user.erasure_requested", { requestsErasure: true });

type UserEvent = EventOf<typeof Registered | typeof EmailChanged | typeof ErasureRequested>;

export class User extends BaseAggregate<UserEvent> {
  static readonly events = [Registered, EmailChanged, ErasureRequested];

  email = "";
  name = "";

  apply(e: UserEvent) {
    switch (e.name) {
      case "user.registered":
        this.email = e.payload.email;
        this.name = e.payload.name;
        break;
      case "user.email_changed":
        this.email = e.payload.email;
        break;
      case "user.erasure_requested":
        break;
      default:
        throw new Error(`unknown event ${(e as { name: string }).name}`);
    }
  }

  register(email: string, name: string, piiId?: string) {
    this.recordThat(Registered, { email, name }, { piiId });
  }
  changeEmail(email: string, piiId?: string) {
    this.recordThat(EmailChanged, { email }, { piiId });
  }
  requestErasure(piiId: string) {
    this.recordThat(ErasureRequested, {}, { piiId });
  }
}

export const newUser = (id: string = crypto.randomUUID()) => {
  const u = new User();
  u.id = id;
  return u;
};
