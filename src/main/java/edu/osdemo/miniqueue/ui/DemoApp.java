package edu.osdemo.miniqueue.ui;

import javafx.application.Application;
import javafx.scene.Scene;
import javafx.stage.Stage;

public final class DemoApp extends Application {
    @Override
    public void start(Stage stage) {
        MainController controller = new MainController();
        Scene scene = new Scene(controller.createView(), 1200, 800);
        stage.setTitle("Producer–Consumer | OS Synchronization Lab");
        stage.setMinWidth(980);
        stage.setMinHeight(680);
        stage.setScene(scene);
        stage.show();
        controller.startTelemetry();
        stage.setOnCloseRequest(event -> controller.shutdown());
    }

    public static void main(String[] args) {
        launch(args);
    }
}
