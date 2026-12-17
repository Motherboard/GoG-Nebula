mod covers;
mod state;
mod worker;

slint::include_modules!();

fn main() {
    let ui = MainWindow::new().expect("failed to initialize Slint window");
    ui.run().expect("failed to run Slint event loop");
}
