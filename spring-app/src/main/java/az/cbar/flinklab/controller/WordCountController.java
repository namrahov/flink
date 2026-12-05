package az.cbar.flinklab.controller;

import az.cbar.flinklab.model.WordCountResult;
import az.cbar.flinklab.service.WordCountService;
import az.cbar.flinklab.util.TextFileUtils;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.multipart.MultipartFile;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api/word-count")
public class WordCountController {

    private final WordCountService wordCountService;

    public WordCountController(WordCountService wordCountService) {
        this.wordCountService = wordCountService;
    }

    /**
     * Accepts a .txt file (multipart field "file"), counts its words with Flink and prints the counts to the console.
     * Example: curl.exe -F "file=@sample.txt" http://localhost:8085/api/word-count
     */
    @PostMapping(consumes = MediaType.MULTIPART_FORM_DATA_VALUE)
    public WordCountResult countWords(@RequestParam("file") MultipartFile file) throws Exception {
        String fileName = file.getOriginalFilename() == null ? "upload.txt" : file.getOriginalFilename();
        if (file.isEmpty()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "File is empty");
        }
        if (!TextFileUtils.isTxt(fileName)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Only .txt files are accepted");
        }
        return wordCountService.count(fileName, TextFileUtils.readLines(file));
    }
}
