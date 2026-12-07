using System;
using System.IO;
using System.Runtime.Serialization;
using System.Runtime.Serialization.Json;

namespace WpfPipeMessenger
{
    public enum MessageContentType
    {
        Text = 0,
        Image = 1,
        Audio = 2,
        Video = 3,
        HistorySyncRequest = 4
    }

    [DataContract]
    public class PipeMessage
    {
        [DataMember]
        public string Id { get; set; }

        [DataMember]
        public string SenderId { get; set; }

        [DataMember]
        public DateTime Timestamp { get; set; }

        [DataMember]
        public MessageContentType ContentType { get; set; }

        [DataMember]
        public string TextContent { get; set; }

        [DataMember]
        public string FileName { get; set; }

        [DataMember]
        public byte[] MediaBytes { get; set; }

        public PipeMessage()
        {
            Id = Guid.NewGuid().ToString();
            Timestamp = DateTime.Now;
        }

        public string DisplayHeader
        {
            get
            {
                string typeLabel = ContentType.ToString();
                if (ContentType == MessageContentType.Text)
                    return $"[{Timestamp:HH:mm:ss}] {SenderId}: {TextContent}";
                return $"[{Timestamp:HH:mm:ss}] {SenderId} stuurde {typeLabel}: {FileName} ({FormatBytes(MediaBytes?.Length ?? 0)})";
            }
        }

        private static string FormatBytes(long bytes)
        {
            if (bytes >= 1048576) return $"{bytes / 1048576.0:F2} MB";
            if (bytes >= 1024) return $"{bytes / 1024.0:F1} KB";
            return $"{bytes} B";
        }

        public byte[] Serialize()
        {
            var serializer = new DataContractJsonSerializer(typeof(PipeMessage));
            using (var ms = new MemoryStream())
            {
                serializer.WriteObject(ms, this);
                return ms.ToArray();
            }
        }

        public static PipeMessage Deserialize(byte[] data)
        {
            var serializer = new DataContractJsonSerializer(typeof(PipeMessage));
            using (var ms = new MemoryStream(data))
            {
                return (PipeMessage)serializer.ReadObject(ms);
            }
        }
    }
}
