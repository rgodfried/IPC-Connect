using System;
using System.Collections.ObjectModel;
using System.Diagnostics;
using System.IO;
using System.Reflection;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Input;
using System.Windows.Media;
using System.Windows.Media.Imaging;
using Microsoft.Win32;

namespace WpfPipeMessenger
{
    public partial class MainWindow : Window
    {
        private readonly PipeManager _pipeManager;
        private readonly ObservableCollection<PipeMessage> _messages = new ObservableCollection<PipeMessage>();
        private PipeMessage _selectedMediaMessage;
        private string _tempMediaFilePath;

        public MainWindow()
        {
            InitializeComponent();
            MessagesListBox.ItemsSource = _messages;

            _pipeManager = new PipeManager();
            _pipeManager.RoleChanged += OnRoleChanged;
            _pipeManager.MessageReceived += OnMessageReceived;
            _pipeManager.TransferProgressChanged += OnTransferProgressChanged;
            _pipeManager.StatusLog += OnStatusLog;
            _pipeManager.Start();
        }

        private void OnRoleChanged(NodeRole role)
        {
            Dispatcher.Invoke(() =>
            {
                switch (role)
                {
                    case NodeRole.Server:
                        StatusIndicator.Fill = new SolidColorBrush(Color.FromRgb(37, 99, 235)); // Blauw
                        RoleTitleText.Text = $"Actief als SERVER ({_pipeManager.InstanceId})";
                        Title = $"WPF Pipe Messenger - SERVER [{_pipeManager.InstanceId}]";
                        break;
                    case NodeRole.Client:
                        StatusIndicator.Fill = new SolidColorBrush(Color.FromRgb(16, 185, 129)); // Groen
                        RoleTitleText.Text = $"Actief als CLIENT ({_pipeManager.InstanceId})";
                        Title = $"WPF Pipe Messenger - CLIENT [{_pipeManager.InstanceId}]";
                        break;
                    case NodeRole.Connecting:
                        StatusIndicator.Fill = new SolidColorBrush(Color.FromRgb(245, 158, 11)); // Oranje
                        RoleTitleText.Text = $"Verbinden / Failover ({_pipeManager.InstanceId})...";
                        break;
                }
            });
        }

        private void OnStatusLog(string status)
        {
            Dispatcher.Invoke(() =>
            {
                StatusDetailText.Text = status;
            });
        }

        private void OnTransferProgressChanged(double percentage, string statusText)
        {
            Dispatcher.Invoke(() =>
            {
                ProgressPanel.Visibility = Visibility.Visible;
                TransferProgressBar.Value = percentage;
                ProgressStatusText.Text = statusText;

                if (percentage >= 100)
                {
                    // Verberg voortgangsbalk kort na voltooiing
                    var timer = new System.Windows.Threading.DispatcherTimer
                    {
                        Interval = TimeSpan.FromSeconds(2)
                    };
                    timer.Tick += (s, e) =>
                    {
                        timer.Stop();
                        if (TransferProgressBar.Value >= 100)
                        {
                            ProgressPanel.Visibility = Visibility.Collapsed;
                        }
                    };
                    timer.Start();
                }
            });
        }

        private void OnMessageReceived(PipeMessage message)
        {
            Dispatcher.Invoke(() =>
            {
                _messages.Add(message);
                MessagesListBox.SelectedItem = message;
                MessagesListBox.ScrollIntoView(message);
            });
        }

        private void MessagesListBox_SelectionChanged(object sender, SelectionChangedEventArgs e)
        {
            var msg = MessagesListBox.SelectedItem as PipeMessage;
            if (msg == null) return;

            StopAndResetMedia();

            if (msg.ContentType == MessageContentType.Text || msg.MediaBytes == null || msg.MediaBytes.Length == 0)
            {
                _selectedMediaMessage = null;
                SaveMediaButton.Visibility = Visibility.Collapsed;
                NoMediaPlaceholder.Visibility = Visibility.Visible;
                MediaTitleText.Text = $"Tekstbericht van {msg.SenderId}";
                return;
            }

            _selectedMediaMessage = msg;
            SaveMediaButton.Visibility = Visibility.Visible;
            NoMediaPlaceholder.Visibility = Visibility.Collapsed;
            MediaTitleText.Text = $"{msg.FileName} ({msg.SenderId})";

            if (msg.ContentType == MessageContentType.Image)
            {
                try
                {
                    var bitmap = new BitmapImage();
                    using (var ms = new MemoryStream(msg.MediaBytes))
                    {
                        bitmap.BeginInit();
                        bitmap.CacheOption = BitmapCacheOption.OnLoad;
                        bitmap.StreamSource = ms;
                        bitmap.EndInit();
                        bitmap.Freeze();
                    }
                    PreviewImage.Source = bitmap;
                    PreviewImage.Visibility = Visibility.Visible;
                }
                catch (Exception ex)
                {
                    MessageBox.Show($"Kon afbeelding niet laden: {ex.Message}", "Fout", MessageBoxButton.OK, MessageBoxImage.Error);
                }
            }
            else if (msg.ContentType == MessageContentType.Audio || msg.ContentType == MessageContentType.Video)
            {
                try
                {
                    string ext = Path.GetExtension(msg.FileName);
                    if (string.IsNullOrWhiteSpace(ext))
                        ext = msg.ContentType == MessageContentType.Audio ? ".mp3" : ".mp4";

                    _tempMediaFilePath = Path.Combine(Path.GetTempPath(), $"pipe_media_{Guid.NewGuid():N}{ext}");
                    File.WriteAllBytes(_tempMediaFilePath, msg.MediaBytes);

                    PreviewMedia.Source = new Uri(_tempMediaFilePath);
                    PreviewMedia.Visibility = Visibility.Visible;
                    MediaControlsPanel.Visibility = Visibility.Visible;
                    PreviewMedia.Play();
                }
                catch (Exception ex)
                {
                    MessageBox.Show($"Kon media niet afspelen: {ex.Message}", "Fout", MessageBoxButton.OK, MessageBoxImage.Error);
                }
            }
        }

        private void StopAndResetMedia()
        {
            try
            {
                PreviewMedia.Stop();
                PreviewMedia.Source = null;
            }
            catch { }

            PreviewMedia.Visibility = Visibility.Collapsed;
            PreviewImage.Visibility = Visibility.Collapsed;
            PreviewImage.Source = null;
            MediaControlsPanel.Visibility = Visibility.Collapsed;

            if (!string.IsNullOrEmpty(_tempMediaFilePath) && File.Exists(_tempMediaFilePath))
            {
                try { File.Delete(_tempMediaFilePath); } catch { }
                _tempMediaFilePath = null;
            }
        }

        private async void SendTextButton_Click(object sender, RoutedEventArgs e)
        {
            string text = MessageTextBox.Text?.Trim();
            if (string.IsNullOrEmpty(text)) return;

            MessageTextBox.Clear();
            var msg = new PipeMessage
            {
                ContentType = MessageContentType.Text,
                TextContent = text
            };
            await _pipeManager.SendMessageAsync(msg);
        }

        private void MessageTextBox_KeyDown(object sender, KeyEventArgs e)
        {
            if (e.Key == Key.Enter)
            {
                SendTextButton_Click(sender, e);
            }
        }

        private async void SendImageButton_Click(object sender, RoutedEventArgs e)
        {
            await PickAndSendFileAsync(MessageContentType.Image, "Afbeeldingen|*.png;*.jpg;*.jpeg;*.bmp;*.gif");
        }

        private async void SendAudioButton_Click(object sender, RoutedEventArgs e)
        {
            await PickAndSendFileAsync(MessageContentType.Audio, "Audiobestanden|*.mp3;*.wav;*.wma;*.m4a");
        }

        private async void SendVideoButton_Click(object sender, RoutedEventArgs e)
        {
            await PickAndSendFileAsync(MessageContentType.Video, "Videobestanden|*.mp4;*.wmv;*.avi;*.mkv;*.mov");
        }

        private async System.Threading.Tasks.Task PickAndSendFileAsync(MessageContentType type, string filter)
        {
            var dlg = new OpenFileDialog { Filter = filter };
            if (dlg.ShowDialog() == true)
            {
                try
                {
                    byte[] bytes = File.ReadAllBytes(dlg.FileName);
                    var msg = new PipeMessage
                    {
                        ContentType = type,
                        FileName = Path.GetFileName(dlg.FileName),
                        MediaBytes = bytes
                    };
                    await _pipeManager.SendMessageAsync(msg);
                }
                catch (Exception ex)
                {
                    MessageBox.Show($"Fout bij lezen of verzenden van bestand: {ex.Message}", "Fout", MessageBoxButton.OK, MessageBoxImage.Error);
                }
            }
        }

        private void SaveMediaButton_Click(object sender, RoutedEventArgs e)
        {
            if (_selectedMediaMessage == null || _selectedMediaMessage.MediaBytes == null) return;

            var dlg = new SaveFileDialog
            {
                FileName = _selectedMediaMessage.FileName ?? "bestand",
                Filter = "Alle bestanden|*.*"
            };

            if (dlg.ShowDialog() == true)
            {
                try
                {
                    File.WriteAllBytes(dlg.FileName, _selectedMediaMessage.MediaBytes);
                    MessageBox.Show("Bestand succesvol opgeslagen!", "Opgeslagen", MessageBoxButton.OK, MessageBoxImage.Information);
                }
                catch (Exception ex)
                {
                    MessageBox.Show($"Opslaan mislukt: {ex.Message}", "Fout", MessageBoxButton.OK, MessageBoxImage.Error);
                }
            }
        }

        private void PlayMediaButton_Click(object sender, RoutedEventArgs e) => PreviewMedia.Play();
        private void PauseMediaButton_Click(object sender, RoutedEventArgs e) => PreviewMedia.Pause();
        private void StopMediaButton_Click(object sender, RoutedEventArgs e) => PreviewMedia.Stop();

        private void NewInstanceButton_Click(object sender, RoutedEventArgs e)
        {
            string exePath = Assembly.GetExecutingAssembly().Location;
            Process.Start(exePath);
        }

        private void Window_Closing(object sender, System.ComponentModel.CancelEventArgs e)
        {
            StopAndResetMedia();
            _pipeManager.Dispose();
        }
    }
}
