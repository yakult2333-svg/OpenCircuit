import SwiftUI

/// 小 G 健康同步 — settings for `GatewayHealthUpload`.
///
/// Shows sync METADATA only (last success, last error category, sample count of the last
/// round). The token is write-only here: the field starts empty and the row only ever says
/// whether one is configured — it is never read back out of the Keychain into the UI.
struct GatewayHealthSyncView: View {
    @AppStorage("ghu.enabled") private var enabled = false
    @AppStorage("ghu.endpoint") private var endpoint = GatewayHealthUpload.defaultEndpoint
    @ObservedObject private var uploader = GatewayHealthUpload.shared
    @State private var tokenDraft = ""
    @State private var tokenSaved = false

    var body: some View {
        Form {
            Section("小 G 健康同步") {
                Toggle("启用上传", isOn: $enabled)
                Text("开启后，戒指同步进本机的数据会增量上传到你自己的 VPS，供小 G 在聊天里看见。包含白天和夜间皮温，分开统计。不上传 Apple Health，不经过任何第三方。")
                    .font(.caption).foregroundStyle(.secondary)
            }

            ArchiveRecoverySection()

            if enabled {
                Section("服务器") {
                    TextField("上传地址", text: $endpoint)
                        .textContentType(.URL)
                        .autocapitalization(.none)
                        .disableAutocorrection(true)
                        .font(.footnote.monospaced())
                    SecureField("上传 token（保存后不再显示）", text: $tokenDraft)
                        .autocapitalization(.none)
                        .disableAutocorrection(true)
                    HStack {
                        Button(tokenSaved ? "已保存" : "保存 token") {
                            tokenSaved = KeychainToken.save(tokenDraft)
                            if tokenSaved { tokenDraft = "" }
                        }
                        .disabled(tokenDraft.isEmpty)
                        Spacer()
                        Text(KeychainToken.hasToken ? "已配置 token" : "未配置 token")
                            .font(.caption)
                            .foregroundStyle(KeychainToken.hasToken ? .green : .orange)
                    }
                }

                Section("状态") {
                    LabeledContent("最近成功", value: uploader.lastSuccessAt?.formatted(date: .numeric, time: .shortened) ?? "从未")
                    LabeledContent("上一轮样本数", value: "\(uploader.lastRoundCount)")
                    if let warning = uploader.stepWarning {
                        Text(warning).font(.footnote).foregroundStyle(.orange)
                    }
                    Text("本机钥匙串按服务器和戒指保存最近 7 天准备上传的步数上限。当天总数低于记录时暂停该日步数，追平后自动恢复。卸载或更换签名后可能失效。")
                        .font(.caption).foregroundStyle(.secondary)
                    if let error = uploader.lastError {
                        LabeledContent("最近错误", value: error)
                            .foregroundStyle(.orange)
                    }
                    Button {
                        Task { await uploader.synchronize(manual: true) }
                    } label: {
                        Label(uploader.isSyncing ? "同步中…" : "立即同步（7 天全扫）", systemImage: "arrow.triangle.2.circlepath")
                    }
                    .disabled(uploader.isSyncing)
                    Text("自动同步会跳过服务器已确认的读数。断网或未收到完整回执时会重试。「立即同步」会重新发送近 7 天的读数，供补传和核对。")
                        .font(.caption).foregroundStyle(.secondary)
                }
            }
        }
        .navigationTitle("小 G 健康同步")
        .onAppear { uploader.refreshPublishedState() }
    }
}
