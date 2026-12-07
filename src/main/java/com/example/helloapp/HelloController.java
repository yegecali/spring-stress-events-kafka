package com.example.helloapp;

import com.example.helloapp.generated.model.HelloResponse;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class HelloController {

    @GetMapping("/hello")
    public ResponseEntity<HelloResponse> getHello() {
        HelloResponse response = new HelloResponse().message("Hola Mundo");
        return ResponseEntity.ok(response);
    }
}
