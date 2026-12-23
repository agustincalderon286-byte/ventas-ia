export const EXPANSION_CITIES = ["Houston", "Austin", "Birmingham", "Prescott", "Miami", "Chicago-Daniel", "Chicago"];
export const EXPANSION_TEMPERATURES = ["cold", "warm", "hot"];
export const EXPANSION_STATUSES = ["pending", "scheduled", "sent", "accepted", "bounced", "replied"];
export const EXPANSION_MAX_BATCH_SIZE = 5;
export const EXPANSION_MIN_INTERVAL = 5;
export const EXPANSION_DEFAULT_INTERVAL = 15;

const cityPattern = /^(Chicago[\s\-–—_]+Daniel|Houston|Austin|Birmingham|Prescott|Miami)(?:\s*[:|/\-–—_.]+\s*|\s+)(.+)$/i;
export const archivedExpansionLeadFilter = { status: "archived", campaignDetachedAt: null, fullName: cityPattern };

export function expansionCompany(name) {
  const match = String(name || "").trim().match(cityPattern);
  if (!match?.[2].trim()) return null;
  const key = match[1].toLowerCase().replace(/[^a-z]/g, "");
  const city = EXPANSION_CITIES.find(value => value.toLowerCase().replace("-", "") === key);
  return { city, company: match[2].trim() };
}

export function expansionModels(mongoose) {
  const { Schema, models } = mongoose;
  const ref = Schema.Types.ObjectId;
  const options = { timestamps: true };
  const contact = new Schema({
    city: { type: String, enum: EXPANSION_CITIES, required: true },
    company: { type: String, required: true },
    email: String, phone: String, website: String, type: String,
    temperature: { type: String, enum: EXPANSION_TEMPERATURES, default: "cold" },
    deliveryStatus: { type: String, enum: EXPANSION_STATUSES, default: "pending" },
    blockedEmail: String, needsReview: Boolean, lastSentAt: Date, acceptedAt: Date, bouncedAt: Date, repliedAt: Date,
    campaign: String, campaignId: ref, batchId: ref, queuedBatchId: ref,
    archivedAt: Date, notes: String,
    originalLeadId: { type: ref, unique: true, sparse: true },
    hotLeadId: ref, convertedAt: Date,
  }, options);
  contact.index({ city: 1, convertedAt: 1, updatedAt: -1, _id: -1 });
  contact.index({ email: 1 });
  contact.index({ city: 1, campaignId: 1, convertedAt: 1, updatedAt: -1, _id: -1 });
  const campaign = new Schema({
    city: { type: String, enum: EXPANSION_CITIES, required: true },
    name: { type: String, required: true, maxlength: 120 },
    subject: { type: String, maxlength: 140 },
    message: { type: String, maxlength: 12000 },
    createdBy: String,
  }, options);
  campaign.index({ city: 1, name: 1 });
  const recipient = new Schema({
    contactId: { type: ref, required: true },
    email: { type: String, required: true },
    state: { type: String, default: "scheduled" },
    attemptedAt: Date, sentAt: Date, acceptedAt: Date, bouncedAt: Date, repliedAt: Date,
    reason: String,
  });
  const replySource = new Schema({ uid: Number, messageId: String, email: String }, { _id: false });
  const batch = new Schema({
    city: { type: String, enum: EXPANSION_CITIES, required: true },
    campaign: { type: String, required: true },
    subject: String, message: String, owner: String,
    status: { type: String, enum: ["draft", "scheduled", "paused", "completed", "cancelled"], default: "scheduled" },
    nextAt: Date, intervalMinutes: Number, pauseReason: String,
    requestedAt: Date, revision: String, preparedBy: String, approvedBy: String, approvedAt: Date,
    replySource,
    idempotencyScope: { type: String, unique: true, sparse: true },
    recipients: [recipient],
  }, options);
  batch.index({ status: 1, nextAt: 1 });
  batch.index({ "recipients._id": 1 });
  const event = new Schema({
    _id: String, contactId: { type: ref, required: true, index: true }, batchId: ref,
    kind: String, note: String, message: String, replySource, actor: String, at: { type: Date, default: Date.now },
  }, { versionKey: false });
  const state = new Schema({
    _id: String, nextDispatchAt: Date, lastUid: Number, inboxCheckedAt: Date, inboxError: String,
  }, { versionKey: false });
  return {
    campaigns: models.MetalworksOutreachCampaign || mongoose.model("MetalworksOutreachCampaign", campaign),
    contacts: models.MetalworksCampaignContact || mongoose.model("MetalworksCampaignContact", contact),
    batches: models.MetalworksExpansionBatch || mongoose.model("MetalworksExpansionBatch", batch),
    events: models.MetalworksExpansionEvent || mongoose.model("MetalworksExpansionEvent", event),
    state: models.MetalworksExpansionState || mongoose.model("MetalworksExpansionState", state),
  };
}

export function pauseExpansionBatch(batch, reason) {
  batch.status = "paused";
  batch.nextAt = null;
  batch.pauseReason = reason;
  const pending = batch.recipients.filter(item => item.state === "scheduled");
  for (const item of pending) item.state = "pending";
  return pending.map(item => item.contactId);
}

export function closeExpansionBatch(batch) {
  if (batch.status !== "scheduled" ||
      batch.recipients.some(item => ["scheduled", "sending"].includes(item.state))) return;
  batch.status = "completed";
  batch.nextAt = null;
}
