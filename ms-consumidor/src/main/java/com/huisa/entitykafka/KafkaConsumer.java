package com.huisa.entitykafka;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.huisa.entity.Producto;

@Service
public class KafkaConsumer {
   
	@KafkaListener(topics = "produc_topic", groupId = "group-id")
	public void cosume (String message) {
		System.out.println("Mensaje recibido:"+ message);
	
		ObjectMapper objectMapper = new ObjectMapper(); 
		try {
			Producto producto = objectMapper.readValue(message, Producto.class); 
		    System.out.println("id: " + producto.getId()); 	
		    System.out.println("Nombre: " + producto.getName()); 
		    System.out.println("Descripcion: " + producto.getDescripcion()); 
		}catch(Exception e) {
			e.printStackTrace();
			
		}
		
	
	}
}
