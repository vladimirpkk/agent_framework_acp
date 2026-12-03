// Layer 1: Pure Scenario-Agnostic ACP Session Runtime Kernel
export * from "./kernel/index.js";

// Layer 2: Official Built-in Chat / Personal Proxy Preset (built on SessionRuntime)
export * as chatProxy from "./presets/chat-proxy/index.js";
export {
  ChatProxyOrchestrator,
  PersonalAgentOrchestrator,
  ChatProxyStore,
  PolicyEngine,
  PolicyValidationError,
  validatePolicyConfig,
  DualTrackCoalescer,
  TurnOutputController,
  TurnAcknowledgement,
  DeliveryFuseError,
  buildChatSessionKey,
  buildChatTurnEnvelope,
  buildChatSessionTools,
  createChatPermissionEvaluator,
  createOwnerNotifyApprover,
} from "./presets/chat-proxy/index.js";
export type {
  ChannelGatewayPort,
  OwnerNotifyPort,
  OwnerNotification,
  OutboundMessage,
  OutboundSendResult,
  GatewayEvent,
  InboundMessageEvent,
  OwnerActivityEvent,
  ControlActionEvent,
  PersonalPrincipal,
  TurnGrant,
  TurnDisposition,
  TurnSummary,
  PolicyConfig,
  RoutingRule,
  DraftOutboxRow,
  DraftStatus,
  DeliveryLedgerRow,
  CoalescedBatch,
  CoalescerConfig,
  PreTriageDecision,
  PreTriageHook,
  ChatProxyOrchestratorOptions,
  ChatProxySnapshot,
} from "./presets/chat-proxy/index.js";
