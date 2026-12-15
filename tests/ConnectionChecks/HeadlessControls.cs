// Test-only replacements for Windows prompts and controls. The production view
// models, Prism commands, dialog parameters and persistence code run unchanged.
namespace System.Windows
{
    internal enum MessageBoxButton { YesNo, OK }
    internal enum MessageBoxImage { Information, Warning, Question, Error }
    internal enum MessageBoxResult { Yes, No }
    internal static class MessageBox
    {
        public static MessageBoxResult Answer = MessageBoxResult.No;
        public static int Calls { get; private set; }
        public static MessageBoxResult Show(string message, string title, MessageBoxButton buttons,
            MessageBoxImage image, MessageBoxResult defaultResult = MessageBoxResult.No)
        {
            Calls++;
            return Answer;
        }
    }

    internal static class Clipboard
    {
        public static void SetText(string text) => throw new NotSupportedException("Use the injected clipboard in tests.");
    }

    internal class Application
    {
        public static Application Current { get; } = new();
        public Threading.Dispatcher Dispatcher { get; } = new();
    }
}

namespace System.Windows.Threading
{
    internal enum DispatcherPriority { Background }
    internal class Dispatcher
    {
        public void BeginInvoke(Action action) => action();
        public void BeginInvoke(DispatcherPriority priority, Action action) => action();
        public void Invoke(Action action) => action();
    }
}

namespace System.Windows.Controls
{
    internal class TextBox { public void ScrollToEnd() { } }
}

namespace Microsoft.Win32
{
    internal class OpenFileDialog
    {
        public static string SelectedPath { get; set; }
        public string Filter { get; set; }
        public string Title { get; set; }
        public string FileName { get; set; }
        public bool? ShowDialog() => (FileName = SelectedPath) != null;
    }
    internal class SaveFileDialog : OpenFileDialog { }
}
