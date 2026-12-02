/**
 * The outbound action vocabulary: what a step can ask the sender to do, and
 * the class it is queued and rate-limited under (one outbox queue per
 * class). Pure data; the single home for both unions.
 */
export type ActionType = "comment.reply" | "dm.send" | "dm.private_reply" | "http.webhook";
export type ActionClass = "comment_reply" | "dm" | "internal";

export const actionClassOf = (type: ActionType): ActionClass => {
  switch (type) {
    case "comment.reply": return "comment_reply";
    case "dm.send":
    case "dm.private_reply": return "dm";
    case "http.webhook": return "internal";
  }
};
