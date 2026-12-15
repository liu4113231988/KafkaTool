using System.Windows;

namespace KafkaToolWpf.Views
{
    public partial class ResetPreviewDialog : Window
    {
        private ResetPreviewDialog(string text)
        {
            InitializeComponent();
            Owner = Application.Current.MainWindow;
            Preview.Text = text;
        }

        internal static bool Confirm(string text) => new ResetPreviewDialog(text).ShowDialog() == true;

        private void ConfirmClick(object sender, RoutedEventArgs e) => DialogResult = true;
    }
}
