using System;
using System.Collections.Generic;
using System.IO;
using System.IO.Pipes;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace WpfPipeMessenger
{
    public enum NodeRole
    {
        Connecting,
        Server,
        Client
    }

    public class PipeManager : IDisposable
    {
        private const string PipeName = "WpfPipeMessenger_Net48_Channel";
        private const string MutexName = "Global\\WpfPipeMessenger_Net48_ServerMutex";
        private const int ChunkSize = 65536; // 64 KB chunks voor voortgangsbalk bij grote bestanden

        private CancellationTokenSource _cts;
        private Mutex _serverMutex;
        private bool _ownsMutex;

        // Server-side velden
        private readonly List<NamedPipeServerStream> _connectedClients = new List<NamedPipeServerStream>();
        private readonly object _clientsLock = new object();

        // Client-side velden
        private NamedPipeClientStream _clientStream;
        private readonly SemaphoreSlim _clientWriteLock = new SemaphoreSlim(1, 1);

        // Berichtgeschiedenis (bijgehouden door zowel server als clients zodat failover ook geschiedenis behoudt)
        private readonly List<PipeMessage> _messageHistory = new List<PipeMessage>();
        private readonly HashSet<string> _knownMessageIds = new HashSet<string>();
        private readonly object _historyLock = new object();

        public string InstanceId { get; }
        public NodeRole CurrentRole { get; private set; } = NodeRole.Connecting;

        public event Action<NodeRole> RoleChanged;
        public event Action<PipeMessage> MessageReceived;
        public event Action<double, string> TransferProgressChanged;
        public event Action<string> StatusLog;

        public PipeManager()
        {
            InstanceId = "App-" + Guid.NewGuid().ToString("N").Substring(0, 5).ToUpper();
            _cts = new CancellationTokenSource();
        }

        public void Start()
        {
            Task.Run(() => LifecycleLoopAsync(_cts.Token));
        }

        private void SetRole(NodeRole role)
        {
            CurrentRole = role;
            RoleChanged?.Invoke(role);
        }

        private async Task LifecycleLoopAsync(CancellationToken token)
        {
            while (!token.IsCancellationRequested)
            {
                SetRole(NodeRole.Connecting);
                bool acquiredServerRole = false;

                try
                {
                    bool createdNew;
                    _serverMutex = new Mutex(true, MutexName, out createdNew);
                    if (createdNew)
                    {
                        acquiredServerRole = true;
                        _ownsMutex = true;
                    }
                    else
                    {
                        // Probeer kort of de vorige server hem net heeft losgelaten
                        try
                        {
                            if (_serverMutex.WaitOne(150))
                            {
                                acquiredServerRole = true;
                                _ownsMutex = true;
                            }
                        }
                        catch (AbandonedMutexException)
                        {
                            acquiredServerRole = true;
                            _ownsMutex = true;
                        }
                    }
                }
                catch
                {
                    acquiredServerRole = false;
                }

                if (acquiredServerRole)
                {
                    StatusLog?.Invoke($"[{InstanceId}] Gestart als SERVER.");
                    SetRole(NodeRole.Server);
                    await RunAsServerAsync(token);
                    ReleaseServerMutex();
                }
                else
                {
                    ReleaseServerMutex();
                    StatusLog?.Invoke($"[{InstanceId}] Server gevonden. Verbinden als CLIENT...");
                    await RunAsClientAsync(token);
                }

                if (!token.IsCancellationRequested)
                {
                    StatusLog?.Invoke($"[{InstanceId}] Verbinding verbroken. Herverbinden / rol bepalen...");
                    await Task.Delay(300, token);
                }
            }
        }

        private void ReleaseServerMutex()
        {
            if (_serverMutex != null)
            {
                if (_ownsMutex)
                {
                    try { _serverMutex.ReleaseMutex(); } catch { }
                    _ownsMutex = false;
                }
                try { _serverMutex.Dispose(); } catch { }
                _serverMutex = null;
            }
        }

        private async Task RunAsServerAsync(CancellationToken token)
        {
            while (!token.IsCancellationRequested)
            {
                NamedPipeServerStream serverPipe = null;
                try
                {
                    serverPipe = new NamedPipeServerStream(
                        PipeName,
                        PipeDirection.InOut,
                        NamedPipeServerStream.MaxAllowedServerInstances,
                        PipeTransmissionMode.Byte,
                        PipeOptions.Asynchronous);

                    using (token.Register(() => { try { serverPipe.Dispose(); } catch { } }))
                    {
                        await Task.Factory.FromAsync(serverPipe.BeginWaitForConnection, serverPipe.EndWaitForConnection, null);
                    }

                    if (token.IsCancellationRequested)
                    {
                        serverPipe.Dispose();
                        break;
                    }

                    lock (_clientsLock)
                    {
                        _connectedClients.Add(serverPipe);
                    }

                    StatusLog?.Invoke($"Nieuwe client verbonden (totaal: {_connectedClients.Count}).");
                    var connectedPipe = serverPipe;
                    _ = Task.Run(() => HandleClientConnectionOnServerAsync(connectedPipe, token));
                }
                catch
                {
                    serverPipe?.Dispose();
                    if (token.IsCancellationRequested) break;
                    await Task.Delay(100, token);
                }
            }

            lock (_clientsLock)
            {
                foreach (var c in _connectedClients)
                {
                    try { c.Dispose(); } catch { }
                }
                _connectedClients.Clear();
            }
        }

        private async Task HandleClientConnectionOnServerAsync(NamedPipeServerStream clientPipe, CancellationToken token)
        {
            try
            {
                while (!token.IsCancellationRequested && clientPipe.IsConnected)
                {
                    var msg = await ReadFrameAsync(clientPipe, true, token);
                    if (msg == null) break;

                    if (msg.ContentType == MessageContentType.HistorySyncRequest)
                    {
                        List<PipeMessage> snapshot;
                        lock (_historyLock)
                        {
                            snapshot = _messageHistory.ToList();
                        }

                        StatusLog?.Invoke($"Geschiedenis synchroniseren ({snapshot.Count} berichten) naar {msg.SenderId}...");
                        foreach (var histMsg in snapshot)
                        {
                            await WriteFrameAsync(clientPipe, histMsg, false, token);
                        }
                    }
                    else
                    {
                        AddToHistoryIfNew(msg);
                        MessageReceived?.Invoke(msg);
                        await BroadcastFromServerAsync(msg, clientPipe, token);
                    }
                }
            }
            catch
            {
                // Client verbroken
            }
            finally
            {
                lock (_clientsLock)
                {
                    _connectedClients.Remove(clientPipe);
                }
                try { clientPipe.Dispose(); } catch { }
                StatusLog?.Invoke($"Client losgekoppeld (actief: {_connectedClients.Count}).");
            }
        }

        private async Task BroadcastFromServerAsync(PipeMessage msg, NamedPipeServerStream excludePipe, CancellationToken token)
        {
            List<NamedPipeServerStream> targets;
            lock (_clientsLock)
            {
                targets = _connectedClients.Where(c => c != excludePipe && c.IsConnected).ToList();
            }

            foreach (var target in targets)
            {
                try
                {
                    await WriteFrameAsync(target, msg, false, token);
                }
                catch
                {
                    // Wordt opgeruimd in de leeslus van die client
                }
            }
        }

        private async Task RunAsClientAsync(CancellationToken token)
        {
            try
            {
                using (_clientStream = new NamedPipeClientStream(".", PipeName, PipeDirection.InOut, PipeOptions.Asynchronous))
                {
                    await _clientStream.ConnectAsync(2000, token);
                    SetRole(NodeRole.Client);
                    StatusLog?.Invoke($"[{InstanceId}] Verbonden met server als CLIENT.");

                    // Vraag direct de berichtgeschiedenis op bij de server
                    var syncRequest = new PipeMessage
                    {
                        SenderId = InstanceId,
                        ContentType = MessageContentType.HistorySyncRequest,
                        TextContent = "SYNC"
                    };
                    await SendClientMessageAsync(syncRequest, false, token);

                    while (!token.IsCancellationRequested && _clientStream.IsConnected)
                    {
                        var msg = await ReadFrameAsync(_clientStream, true, token);
                        if (msg == null) break;

                        if (AddToHistoryIfNew(msg))
                        {
                            MessageReceived?.Invoke(msg);
                        }
                    }
                }
            }
            catch
            {
                // Server is weggevallen of niet bereikbaar
            }
            finally
            {
                _clientStream = null;
            }
        }

        private bool AddToHistoryIfNew(PipeMessage msg)
        {
            if (msg == null || msg.ContentType == MessageContentType.HistorySyncRequest)
                return false;

            lock (_historyLock)
            {
                if (_knownMessageIds.Contains(msg.Id))
                    return false;

                _knownMessageIds.Add(msg.Id);
                _messageHistory.Add(msg);
                return true;
            }
        }

        public async Task SendMessageAsync(PipeMessage msg)
        {
            msg.SenderId = InstanceId;
            AddToHistoryIfNew(msg);
            MessageReceived?.Invoke(msg);

            var token = _cts.Token;
            if (CurrentRole == NodeRole.Server)
            {
                TransferProgressChanged?.Invoke(0, $"Verzenden naar clients: {msg.FileName ?? "Tekst"}...");
                List<NamedPipeServerStream> targets;
                lock (_clientsLock)
                {
                    targets = _connectedClients.Where(c => c.IsConnected).ToList();
                }

                if (targets.Count == 0)
                {
                    TransferProgressChanged?.Invoke(100, "Gereed (geen actieve clients verbonden).");
                    return;
                }

                for (int i = 0; i < targets.Count; i++)
                {
                    try
                    {
                        await WriteFrameAsync(targets[i], msg, i == 0, token);
                    }
                    catch { }
                }
                TransferProgressChanged?.Invoke(100, "Verzenden voltooid.");
            }
            else if (CurrentRole == NodeRole.Client && _clientStream != null && _clientStream.IsConnected)
            {
                await SendClientMessageAsync(msg, true, token);
            }
            else
            {
                StatusLog?.Invoke("Kan niet verzenden: nog geen actieve verbinding.");
            }
        }

        private async Task SendClientMessageAsync(PipeMessage msg, bool reportProgress, CancellationToken token)
        {
            await _clientWriteLock.WaitAsync(token);
            try
            {
                if (_clientStream != null && _clientStream.IsConnected)
                {
                    await WriteFrameAsync(_clientStream, msg, reportProgress, token);
                }
            }
            finally
            {
                _clientWriteLock.Release();
            }
        }

        private async Task WriteFrameAsync(Stream stream, PipeMessage msg, bool reportProgress, CancellationToken token)
        {
            byte[] payload = msg.Serialize();
            byte[] lengthPrefix = BitConverter.GetBytes(payload.Length);

            await stream.WriteAsync(lengthPrefix, 0, lengthPrefix.Length, token);

            int total = payload.Length;
            int offset = 0;

            if (reportProgress && total > ChunkSize)
            {
                TransferProgressChanged?.Invoke(0, $"Verzenden ({total / 1048576.0:F1} MB)...");
            }

            while (offset < total)
            {
                int toWrite = Math.Min(ChunkSize, total - offset);
                await stream.WriteAsync(payload, offset, toWrite, token);
                offset += toWrite;

                if (reportProgress && total > ChunkSize)
                {
                    double pct = (double)offset / total * 100.0;
                    TransferProgressChanged?.Invoke(pct, $"Verzenden: {pct:F0}% ({offset / 1048576.0:F1} / {total / 1048576.0:F1} MB)");
                }
            }

            await stream.FlushAsync(token);

            if (reportProgress)
            {
                TransferProgressChanged?.Invoke(100, "Verzenden voltooid.");
            }
        }

        private async Task<PipeMessage> ReadFrameAsync(Stream stream, bool reportProgress, CancellationToken token)
        {
            byte[] lengthBuffer = new byte[4];
            int headerRead = await ReadExactAsync(stream, lengthBuffer, 0, 4, false, 0, token);
            if (headerRead < 4) return null;

            int payloadLength = BitConverter.ToInt32(lengthBuffer, 0);
            if (payloadLength <= 0 || payloadLength > 500 * 1024 * 1024) // Max 500 MB
                return null;

            byte[] payloadBuffer = new byte[payloadLength];
            int bodyRead = await ReadExactAsync(stream, payloadBuffer, 0, payloadLength, reportProgress && payloadLength > ChunkSize, payloadLength, token);
            if (bodyRead < payloadLength) return null;

            if (reportProgress && payloadLength > ChunkSize)
            {
                TransferProgressChanged?.Invoke(100, "Ontvangen voltooid.");
            }

            return PipeMessage.Deserialize(payloadBuffer);
        }

        private async Task<int> ReadExactAsync(Stream stream, byte[] buffer, int offset, int count, bool reportProgress, int totalExpected, CancellationToken token)
        {
            int totalRead = 0;
            while (totalRead < count)
            {
                int toRead = Math.Min(ChunkSize, count - totalRead);
                int read = await stream.ReadAsync(buffer, offset + totalRead, toRead, token);
                if (read == 0) return totalRead;
                totalRead += read;

                if (reportProgress && totalExpected > 0)
                {
                    double pct = (double)totalRead / totalExpected * 100.0;
                    TransferProgressChanged?.Invoke(pct, $"Ontvangen: {pct:F0}% ({totalRead / 1048576.0:F1} / {totalExpected / 1048576.0:F1} MB)");
                }
            }
            return totalRead;
        }

        public void Dispose()
        {
            _cts?.Cancel();
            ReleaseServerMutex();
            try { _clientStream?.Dispose(); } catch { }
        }
    }
}
