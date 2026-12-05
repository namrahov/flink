package az.cbar.flinklab.controller;

import az.cbar.flinklab.model.WordCountJobResult;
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
     * Accepts a .txt file (multipart field "file") and counts its words with a job on the Flink cluster.
     * The counts are printed to the TaskManager stdout: Flink UI -> Task Managers -> Stdout (links in the response).
     * Example: curl.exe -F "file=@sample.txt" http://localhost:8085/api/word-count
     */
    @PostMapping(consumes = MediaType.MULTIPART_FORM_DATA_VALUE)
    public WordCountJobResult countWords(@RequestParam("file") MultipartFile file) throws Exception {
        String fileName = file.getOriginalFilename() == null ? "upload.txt" : file.getOriginalFilename();
        if (file.isEmpty()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "File is empty");
        }
        if (!TextFileUtils.isTxt(fileName)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Only .txt files are accepted");
        }
        return wordCountService.count(file, fileName);
    }
}
